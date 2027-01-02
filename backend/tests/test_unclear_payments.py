"""A payment is either clear and recorded quietly, or unclear and asked about (ask-when-payment-is-unclear).

All texts, names and amounts are synthetic.
"""
import re
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from signed_in import switch_account_language
from test_ingestion_memory_and_purpose import (  # noqa: F401 - fixtures
    GROCERIES, KEDAI, MASKED_INCOMING, add_feedback, answer, at, bca, bca_interpretation, event_row, feedback_rows,
    memory_rows, normalization, notification_owner, owner, result_of, run_claim, tx_for,
)
from test_notification_processing_database import enable_ai, ingest, interpretation, notification

SALARY = "You received IDR 57,000.00 at Salary category."
GUESSED_NAME = "Makan di Warung Contoh"
ASKING_REASONS = ["low_confidence", "model_flagged", "model_fallback", "uncertain_category"]


def kedai(**kwargs):
    return at(notification(KEDAI), **{"version": "1.8.0", **kwargs})


def record(client, monkeypatch, payload, proposal):
    """Record `payload` with the model proposing `proposal`; the result the companion reads."""
    enable_ai(monkeypatch)
    event_id = ingest(client, payload)["results"][0]["event_id"]
    provider = AsyncMock()
    provider.interpret.return_value = proposal
    run_claim(provider)
    return result_of(client, event_id)


def proposal_for(owner, reason):
    """A proposal for the Kedai Awan payment that leaves one doubt."""
    proposal = interpretation(owner).model_copy(update={"merchant": "Kedai Awan"})
    if reason == "low_confidence":
        return proposal.model_copy(update={"confidence": 0.6})
    if reason == "model_flagged":
        return proposal.model_copy(update={"review_reason": "ambiguous_movement"})
    return proposal.model_copy(update={
        "outcome": "needs_review", "direction": None, "description": "", "account_id": None, "category_id": None,
        "kakeibo": None, "amount_evidence": "", "direction_evidence": "", "review_reason": "uncertain_facts",
    })


def open_shop_question(client, owner, monkeypatch, **kwargs):
    result = record(client, monkeypatch, kedai(**kwargs), proposal_for(owner, "low_confidence"))
    return result["event_id"], result["question"]


def reply(question, **values):
    return {"question_id": question["question_id"], "reply_id": str(uuid4()), **values}


def companion_refusal(result):
    """Why a companion would refuse the question: the checks of `PurposeQuestions.inspect`."""
    question, suggestions = result["question"], result["question"]["suggestions"]
    checks = {
        "type": question["type"] == "purpose" and result["type"] in {"expense", "income"},
        "transaction": question["transaction_id"] == result["transaction_id"]
        and (question["direction"], question["amount"], question["currency"]) == (result["type"], result["amount"], "IDR"),
        "id": str(UUID(question["question_id"])) == question["question_id"],
        "prompt": 1 <= len(question["prompt"].strip()) <= 500,
        "text": question["allows_text"] is True and 1 <= question["text_max_length"] <= 200,
        "suggestions": len(suggestions) <= 5 and len({item["id"] for item in suggestions}) == len(suggestions)
        and all(re.fullmatch(r"[A-Za-z0-9_-]{1,16}", item["id"]) and 1 <= len(item["label"].strip()) <= 160
                for item in suggestions),
    }
    return [name for name, passed in checks.items() if not passed]


# --- Payments without a shop -------------------------------------------------------------------


def test_a_borrowed_name_and_merchant_are_only_offered(client, owner, monkeypatch):
    result = record(client, monkeypatch, bca(GROCERIES, version="1.8.0"), bca_interpretation(
        owner, category="makan", merchant="Warung Contoh", description=GUESSED_NAME))
    row = tx_for(result["event_id"])
    assert (row["name"], row["merchant"]) == ("Pengeluaran Groceries", None)
    assert result["description"] == "Pengeluaran Groceries"
    assert str(row["category_id"]) == owner["makan"] and row["kakeibo_type"] == "need"
    [guess] = result["question"]["suggestions"]
    assert (guess["label"], guess["merchant"], guess["category_id"]) == (GUESSED_NAME, "Warung Contoh", owner["makan"])
    accepted = answer(client, result["event_id"], reply(result["question"], suggestion_id=guess["id"]))
    assert accepted.status_code == 200, accepted.text
    row = tx_for(result["event_id"])
    assert (row["name"], row["merchant"], row["review_status"]) == (GUESSED_NAME, "Warung Contoh", "reviewed")


def test_a_borrowed_name_is_only_offered_for_income(client, owner, monkeypatch):
    proposal = bca_interpretation(owner, category="patungan", merchant="Toko Contoh", description="Refund Toko Contoh")
    result = record(client, monkeypatch, bca(SALARY, version="1.8.0"), proposal.model_copy(update={
        "direction": "income", "kakeibo": None, "amount_evidence": "IDR 57,000.00", "direction_evidence": "You received"}))
    row = tx_for(result["event_id"])
    assert (row["name"], row["merchant"]) == ("Pemasukan Salary", None)
    assert [item["label"] for item in result["question"]["suggestions"]] == ["Refund Toko Contoh"]


def test_a_guess_the_owner_used_before_is_offered_once(client, owner, monkeypatch):
    add_feedback(owner, notes=GUESSED_NAME, category="jajan", amount=200_000, weekday=3, hour=19)
    result = record(client, monkeypatch, bca(GROCERIES, version="1.8.0"), bca_interpretation(
        owner, category="makan", description=GUESSED_NAME))
    [past] = [item for item in result["question"]["suggestions"] if item["notes"] == GUESSED_NAME]
    assert past["kind"] != "current" and past["category_id"] == owner["jajan"]


def test_a_named_sender_keeps_the_name_the_owner_gave(client, owner, monkeypatch):
    enable_ai(monkeypatch)
    event_id = ingest(client, bca(MASKED_INCOMING, version="1.8.0"))["results"][0]["event_id"]
    provider = AsyncMock()
    provider.interpret.return_value = bca_interpretation(
        owner, category="patungan", description="Bayar makan bersama").model_copy(update={
            "direction": "income", "kakeibo": None, "amount_evidence": "IDR 57,000.00",
            "direction_evidence": "You received"})
    run_claim(provider)
    pending = result_of(client, event_id)
    assert pending["confirmation"]["type"] == "sender", pending
    client.post(f"/api/ingest/notifications/{event_id}/confirm-sender", json=reply(
        pending["confirmation"], action="name", name="Budi Contoh"))
    run_claim(provider)
    assert tx_for(event_id)["name"] == "Transfer masuk dari Budi Contoh"


# --- Named shops -------------------------------------------------------------------------------


@pytest.mark.parametrize("reason", ASKING_REASONS)
def test_every_doubt_about_a_named_shop_asks(client, owner, monkeypatch, reason):
    if reason == "uncertain_category":
        from app.db.pool import db_conn
        from app.services import notification_application

        with db_conn() as conn:
            conn.execute("UPDATE categories SET is_archived = TRUE WHERE user_id = %s AND id = %s",
                         (owner["user_id"], owner["makan"]))
            conn.commit()
        monkeypatch.setattr(notification_application, "hinted_categories", lambda *_: [])
        result = ingest(client, kedai())["results"][0]
    else:
        result = record(client, monkeypatch, kedai(), proposal_for(owner, reason))
    assert event_row(result["event_id"])["interpretation"]["review_reasons"] == [reason, "purpose_question"]
    row = tx_for(result["event_id"])
    assert row["merchant"] == "Kedai Awan" and row["review_status"] == result["review_status"] == "needs_review"
    assert result["question"]["prompt"] == "Kedai Awan, termasuk apa? Rp125.000 dari Bank Jago · Kantong Utama"
    assert companion_refusal(result) == []


def test_a_sure_category_for_a_named_shop_stays_quiet(client, owner, monkeypatch):
    result = record(client, monkeypatch, kedai(), interpretation(owner).model_copy(
        update={"merchant": "Kedai Awan", "confidence": 0.92}))
    assert result["review_status"] == "auto" and "question" not in result


def test_shop_suggestions_are_categories_with_the_guess_first(client, owner, monkeypatch):
    add_feedback(owner, notes="nasi goreng", category="makan", amount=130_000, weekday=3, hour=19, times=2)
    add_feedback(owner, notes="kopi", category="jajan", amount=130_000, weekday=3, hour=19)
    result = record(client, monkeypatch, kedai(), proposal_for(owner, "low_confidence").model_copy(
        update={"category_id": UUID(owner["belanja"])}))
    suggestions = result["question"]["suggestions"]
    assert [item["label"] for item in suggestions] == ["Belanja", "Makanan & Minuman", "Jajan & Nongkrong"]
    assert {(item["merchant"], item["notes"]) for item in suggestions} == {("Kedai Awan", "Kedai Awan")}
    assert suggestions[0]["kind"] == "current" and len({item["category_id"] for item in suggestions}) == 3


def test_an_answer_keeps_the_shop_and_teaches_it(client, owner, monkeypatch):
    add_feedback(owner, notes="nasi goreng", category="makan", amount=130_000, weekday=3, hour=19)
    event_id, question = open_shop_question(client, owner, monkeypatch)
    chosen = next(item for item in question["suggestions"] if item["category_id"] == owner["makan"])
    assert answer(client, event_id, reply(question, suggestion_id=chosen["id"])).status_code == 200
    row = tx_for(event_id)
    assert (row["name"], row["merchant"], str(row["category_id"]), row["review_status"]) == (
        "Kedai Awan", "Kedai Awan", owner["makan"], "reviewed")
    assert memory_rows(owner)["merchant:kedai awan"]["source"] == "owner"
    following = ingest(client, kedai(days=1))["results"][0]
    provider = AsyncMock()
    if following["status"] != "recorded":
        run_claim(provider)
        following = result_of(client, following["event_id"])
    provider.interpret.assert_not_called()
    assert "question" not in following and following["review_status"] != "needs_review"
    row = tx_for(following["event_id"])
    assert (row["name"], str(row["category_id"])) == ("Kedai Awan", owner["makan"])


@pytest.mark.parametrize("typed,merchant,name,expected_merchant", [
    ("makanan & minuman", None, "Kedai Awan", "Kedai Awan"),
    ("kado ulang tahun", None, "kado ulang tahun", "Kedai Awan"),
    ("Toko Roti Contoh", "Toko Roti Contoh", "Toko Roti Contoh", "Toko Roti Contoh"),
])
def test_typed_answers_for_a_named_shop(client, owner, monkeypatch, typed, merchant, name, expected_merchant):
    from app.main import app
    event_id, question = open_shop_question(client, owner, monkeypatch)
    provider = AsyncMock()
    provider.normalize_purpose.return_value = normalization(
        merchant=merchant, description="apa saja", category_id=owner["makan"], kakeibo="need", offset_category_id=None,
        confidence=0.9)
    monkeypatch.setattr(app.state, "notification_provider", provider, raising=False)
    response = answer(client, event_id, reply(question, text=typed))
    assert response.status_code == 200, response.text
    row = tx_for(event_id)
    assert (row["name"], row["merchant"], str(row["category_id"])) == (name, expected_merchant, owner["makan"])


def test_a_typed_category_without_the_model_keeps_the_shop_and_stays_flagged(client, owner):
    from app.services.purpose_questions import answer_values
    from app.db.pool import db_conn
    with db_conn() as conn, conn.cursor() as cur:
        transaction = {"id": str(uuid4()), "type": "expense"}
        assert answer_values(cur, owner["user_id"], transaction, None, None, "Belanja", "Kedai Awan") == (
            {"name": "Kedai Awan"}, "needs_review")
        assert answer_values(cur, owner["user_id"], transaction, None, None, "Belanja") == (
            {"name": "Belanja"}, "needs_review")


def test_undo_opens_the_question_again_and_forgets_the_shop(client, owner, monkeypatch):
    event_id, question = open_shop_question(client, owner, monkeypatch)
    body = reply(question, suggestion_id=question["suggestions"][0]["id"])
    token = answer(client, event_id, body).json()["undo_token"]
    assert client.post("/api/review/undo", json={"undo_token": token}).status_code == 200
    row = tx_for(event_id)
    assert (row["merchant"], row["review_status"]) == ("Kedai Awan", "needs_review")
    assert result_of(client, event_id)["question"]["question_id"]
    assert "merchant:kedai awan" not in memory_rows(owner)


def test_settling_in_tinjau_closes_the_question(client, owner, monkeypatch):
    event_id, question = open_shop_question(client, owner, monkeypatch)
    queue = client.get("/api/review/queue").json()
    assert [item["event_id"] for item in queue["questions"]] == [event_id] and queue["groups"] == []
    edited = client.patch(f"/api/transactions/{question['transaction_id']}", json={"category_id": owner["makan"]})
    assert edited.status_code == 200, edited.text
    result = result_of(client, event_id)
    assert "question" not in result and result["review_status"] == "reviewed"


def test_a_possible_transfer_keeps_its_own_flow(client, owner, monkeypatch):
    from app.services import notification_application
    from app.services.movement_pairing import PairingDecision

    monkeypatch.setattr(notification_application, "find_counterpart",
                        lambda *_, **__: PairingDecision(ambiguous=True, ambiguous_ids=(str(uuid4()), str(uuid4()))))
    monkeypatch.setattr(notification_application, "flag_ambiguous", lambda *_: None)
    result = record(client, monkeypatch, kedai(), proposal_for(owner, "low_confidence"))
    assert event_row(result["event_id"])["interpretation"]["review_reasons"] == ["low_confidence", "ambiguous_movement"]
    assert "question" not in result


@pytest.mark.parametrize("version,asked", [("1.7.0", False), ("1.8.0", True), ("2.4.10", True)])
def test_companions_get_the_question_they_understand(client, owner, monkeypatch, version, asked):
    result = record(client, monkeypatch, kedai(version=version), proposal_for(owner, "low_confidence"))
    assert ("question" in result) is asked
    if asked:
        assert companion_refusal(result) == []


def test_an_english_account_is_asked_in_english(client, owner, monkeypatch):
    switch_account_language(owner["user_id"], "en")
    _, question = open_shop_question(client, owner, monkeypatch)
    assert question["prompt"] == "What kind of spending is Kedai Awan? Rp125.000 from Bank Jago · Kantong Utama"
    assert question["prompt_code"] == "questions.purpose.expense_shop"
