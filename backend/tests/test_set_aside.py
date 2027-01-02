"""The purchase behind money set aside for a credit bill (ask-purchase-behind-set-aside).

All texts, names and amounts are synthetic: "Paylater Contoh" is the credit account, "Tagihan Contoh" the pocket
its bill money is kept in. Provider calls are mocked; no model is reached.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest

from app.services.openai_notification_provider import ProviderError
from signed_in import leaked, rendered_texts, switch_account_language
from test_arrival_learning import balance, rows_sql, undo
from test_ingestion_memory_and_purpose import answer, at, result_of  # noqa: F401
from test_notification_processing_database import ingest, notification, notification_owner  # noqa: F401 - fixture
from test_text_capture import model_result, owner, provider_with, use_provider  # noqa: F401 - fixture

MIGRATION = Path(__file__).resolve().parents[2] / "db/migrations/V65__set_aside_purchases.sql"
VERSION = "2.5.0"
TODAY = datetime.fromisoformat(notification()["post_time"])


def account(client, **fields):
    return client.post("/api/accounts", json=fields)


def update(client, account_id, **fields):
    return client.patch(f"/api/accounts/{account_id}", json=fields)


def add_pocket(owner, key, name, *, parent="jago", kind="bank", user_id=None):
    owner[key] = str(uuid4())
    rows_sql("INSERT INTO accounts (id, user_id, name, type, parent_id, initial_balance) VALUES (%s, %s, %s, %s, %s, 500000)",
             owner[key], user_id or owner["user_id"], name, kind, owner[parent] if parent else None)
    return owner[key]


@pytest.fixture
def credit(client, owner):
    """A paylater account whose bill money is kept in "Tagihan Contoh"."""
    add_pocket(owner, "bills", "Tagihan Contoh")
    response = account(client, name="Paylater Contoh", type="credit", set_aside_account_id=owner["bills"])
    assert response.status_code == 200, response.text
    owner["credit"] = response.json()["account"]["id"]
    return owner["credit"]


def move_event(amount=48_000, *, source="Kantong Utama", target="Tagihan Contoh", version=VERSION, **when):
    written = f"{amount:,}".replace(",", ".")
    return at(notification(f"Rp{written} has been moved from your {source} Pocket to your {target} Pocket."),
              version=version, **when)


def set_aside(client, amount=48_000, **kwargs):
    result = ingest(client, move_event(amount, **kwargs))["results"][0]
    assert (result["type"], result["status"]) == ("internal_movement", "recorded"), result
    return result


def typed(client, owner, amount=48_000, *, name="Kopi Contoh", account="credit", category="jajan", days=0, hours=0):
    response = client.post("/api/transactions", json={
        "account_id": owner[account], "category_id": owner[category], "type": "expense", "amount": amount,
        "name": name, "date": (TODAY + timedelta(days=days, hours=hours)).isoformat()})
    assert response.status_code == 200, response.text
    return response.json()["transaction_id"]


def purchases(owner):
    return rows_sql("SELECT * FROM transactions WHERE user_id = %s AND account_id = %s AND type = 'expense' ORDER BY created_at, id",
                    owner["user_id"], owner["credit"])


def links(owner):
    return [(str(row["purchase_id"]), row["linked_by"]) for row in
            rows_sql("SELECT purchase_id, linked_by FROM set_aside_purchases WHERE user_id = %s ORDER BY created_at, purchase_id",
                     owner["user_id"])]


def open_questions(client):
    return [item["question"] for item in client.get("/api/review/queue").json()["questions"]
            if item["question"]["type"] == "set_aside_purchase"]


def reply(question, *, suggestion=None, text=None, reply_id=None):
    body = {"question_id": question["question_id"], "reply_id": reply_id or str(uuid4())}
    return {**body, "suggestion_id": suggestion["id"]} if suggestion else {**body, "text": text}


def respond(client, result, body):
    response = answer(client, result["event_id"], body)
    assert response.status_code == 200, response.text
    return response.json()


def refused(client, result, body, status, code):
    response = answer(client, result["event_id"], body)
    assert (response.status_code, response.json()["detail"]["code"]) == (status, code), response.text


def labels(question):
    return [item["label"] for item in question["suggestions"]]


def detail(client, transaction_id):
    return client.get(f"/api/transactions/{transaction_id}").json()["transaction"]


# --- The setting ------------------------------------------------------------------------------------

def test_a_credit_account_remembers_its_pocket(client, owner, credit):
    [row] = [item for item in client.get("/api/accounts").json()["accounts"] if item["id"] == credit]
    assert row["set_aside_account_id"] == owner["bills"]
    # Saving the form again, and choosing the same pocket again, is no conflict.
    assert update(client, credit, name="Paylater Baru").json()["account"]["set_aside_account_id"] == owner["bills"]
    assert update(client, credit, set_aside_account_id=owner["bills"]).status_code == 200
    assert update(client, credit, set_aside_account_id=None).json()["account"]["set_aside_account_id"] is None


def test_every_invalid_pocket_is_refused(client, owner, credit):
    stranger = str(uuid4())
    rows_sql("INSERT INTO users (id, username, password_hash, invite_code) VALUES (%s, %s, 'x', 'TEST')", stranger, f"lain_{stranger[:8]}")
    other = add_pocket(owner, "other", "Kantong Orang Lain", parent=None, user_id=stranger)
    archived = add_pocket(owner, "archived", "Kantong Lama")
    rows_sql("UPDATE accounts SET is_archived = TRUE WHERE id = %s", archived)
    second = account(client, name="Paylater Kedua", type="credit").json()["account"]["id"]
    for pocket, status, code in [
        (other, 404, "account_not_found"), (str(uuid4()), 404, "account_not_found"),
        (archived, 422, "set_aside_pocket_invalid"), (owner["jago"], 422, "set_aside_pocket_invalid"),
        (owner["stockbit"], 422, "set_aside_pocket_invalid"), (credit, 422, "set_aside_pocket_invalid"),
        (owner["bills"], 422, "set_aside_pocket_used"),
    ]:
        for response in (update(client, second, set_aside_account_id=pocket),
                         account(client, name=f"Paylater {uuid4().hex[:6]}", type="credit", set_aside_account_id=pocket)):
            assert (response.status_code, response.json()["detail"]["code"]) == (status, code), response.text
    for response in (update(client, owner["cash"], set_aside_account_id=owner["bca"]),
                     account(client, name="Bank Lain", type="bank", set_aside_account_id=owner["bca"])):
        assert (response.status_code, response.json()["detail"]["code"]) == (422, "set_aside_credit_only")
    assert rows_sql("SELECT set_aside_account_id FROM accounts WHERE id = %s", second)[0]["set_aside_account_id"] is None
    rows_sql("DELETE FROM users WHERE id = %s", stranger)


def test_the_database_keeps_one_pocket_per_credit_account(owner, credit):
    import psycopg

    for statement in ("UPDATE accounts SET set_aside_account_id = %s WHERE id = %s AND type = 'cash'",):
        with pytest.raises(psycopg.errors.CheckViolation):
            rows_sql(statement, owner["bca"], owner["cash"])
    with pytest.raises(psycopg.errors.UniqueViolation):
        rows_sql("INSERT INTO accounts (user_id, name, type, set_aside_account_id) VALUES (%s, 'Paylater Dua', 'credit', %s)",
                 owner["user_id"], owner["bills"])


def test_the_migration_can_run_again(owner, credit, client):
    set_aside(client)
    rows_sql(MIGRATION.read_text().replace("%", "%%"))
    assert len(open_questions(client)) == 1


# --- When it is silent ------------------------------------------------------------------------------

def test_without_a_pocket_nothing_is_asked(client, owner, credit):
    update(client, credit, set_aside_account_id=None)
    assert "question" not in set_aside(client) and open_questions(client) == []
    # Choosing it afterwards asks about later moves only.
    update(client, credit, set_aside_account_id=owner["bills"])
    assert open_questions(client) == []
    assert "question" in set_aside(client, 52_000, days=1)


@pytest.mark.parametrize("amounts", [[48_000], [30_000, 45_000], [10_000, 20_000, 25_000]])
def test_typed_purchases_explain_the_move_silently(client, owner, credit, amounts):
    bought = [typed(client, owner, amount, hours=-1) for amount in amounts]
    before = rows_sql("SELECT * FROM transactions WHERE id = ANY(%s::uuid[]) ORDER BY id", bought)
    result = set_aside(client, sum(amounts))
    assert "question" not in result and open_questions(client) == []
    assert links(owner) == sorted([(item, "match") for item in bought]) or sorted(links(owner)) == sorted((item, "match") for item in bought)
    assert rows_sql("SELECT * FROM transactions WHERE id = ANY(%s::uuid[]) ORDER BY id", bought) == before


def test_money_leaving_the_pocket_and_hand_typed_moves_ask_nothing(client, owner, credit):
    assert "question" not in set_aside(client, source="Tagihan Contoh", target="Kantong Utama")
    response = client.post("/api/movements", json={"source_account_id": owner["main"], "target_account_id": owner["bills"],
                                                   "amount": 48_000, "date": TODAY.isoformat()})
    assert response.status_code == 200
    assert open_questions(client) == [] and rows_sql("SELECT * FROM set_aside_moves WHERE user_id = %s", owner["user_id"]) == []


def test_the_kill_switch_stops_new_questions_only(client, owner, credit, monkeypatch):
    from app.core import config

    first = set_aside(client)
    monkeypatch.setattr(config, "settings", replace(config.settings, set_aside_questions_enabled=False))
    assert "question" not in set_aside(client, 52_000, days=1)
    assert [item["amount"] for item in open_questions(client)] == [48_000]
    respond(client, first, reply(first["question"], suggestion=first["question"]["suggestions"][-1]))
    assert open_questions(client) == []


def test_a_failure_while_asking_keeps_the_recorded_move(client, owner, credit, monkeypatch, caplog):
    from app.services import set_aside as service

    def broken(*_args):
        raise RuntimeError("rahasia contoh")

    monkeypatch.setattr(service, "match_purchases", broken)
    result = set_aside(client)
    assert result["status"] == "recorded" and "question" not in result
    assert any("Set-aside question failed error=RuntimeError" in record.getMessage() for record in caplog.records)
    assert not any("rahasia" in record.getMessage() for record in caplog.records)


# --- Asking -----------------------------------------------------------------------------------------

def test_an_unexplained_move_asks_once_and_records_nothing(client, owner, credit):
    result = set_aside(client)
    question = result["question"]
    assert (question["type"], question["amount"], question["moved_amount"]) == ("set_aside_purchase", 48_000, 48_000)
    assert question["prompt"] == "Belanja apa? Rp48.000 di Paylater Contoh"
    assert labels(question) == ["Bukan belanja"] and question["allows_text"] and question["text_max_length"] == 200
    assert purchases(owner) == []
    # Reading it again, the same notification again and the web all show the same question.
    assert result_of(client, result["event_id"])["question"]["question_id"] == question["question_id"]
    assert [item["question_id"] for item in open_questions(client)] == [question["question_id"]]


def test_a_move_recorded_by_the_background_worker_asks_as_well(client, owner, credit, monkeypatch):
    """With the model switched on, as in production, events are recorded after the phone sent them."""
    from app.services import notification_processing as processing

    provider = use_provider(monkeypatch, provider_with())
    accepted = ingest(client, move_event())["results"][0]
    assert accepted["status"] == "queued" and open_questions(client) == []
    asyncio.run(processing.process_claim(processing.claim_event(), provider))
    result = result_of(client, accepted["event_id"])
    assert result["status"] == "recorded" and result["question"]["amount"] == 48_000


def test_the_question_counts_and_is_found_like_any_waiting_row(client, owner, credit):
    before = client.get("/api/review/summary").json()["attention"]
    result = set_aside(client)
    assert client.get("/api/review/summary").json()["attention"] == before + 1
    [item] = [item for item in client.get("/api/review/queue").json()["questions"] if item["event_id"] == result["event_id"]]
    assert item["transaction"]["id"] == item["question"]["transaction_id"]
    listed = client.get("/api/transactions", params={"waiting": "true"}).json()["transactions"]
    assert [row["id"] for row in listed] == [item["transaction"]["id"]]
    assert detail(client, item["transaction"]["id"])["waiting"] is True
    respond(client, result, reply(result["question"], suggestion=result["question"]["suggestions"][-1]))
    assert client.get("/api/review/summary").json()["attention"] == before
    assert client.get("/api/transactions", params={"waiting": "true"}).json()["transactions"] == []
    assert detail(client, item["transaction"]["id"])["waiting"] is False


@pytest.mark.parametrize("version,asked", [("2.4.10", False), ("2.5.0", True), ("3.0.0", True), (None, False)])
def test_only_companions_that_know_the_question_receive_it(client, owner, credit, version, asked):
    result = set_aside(client, version=version)
    assert ("question" in result) is asked
    assert len(open_questions(client)) == 1


def test_two_equal_purchases_are_offered_instead_of_guessed(client, owner, credit):
    typed(client, owner, name="Kopi Contoh", hours=-1)
    typed(client, owner, name="Roti Contoh", hours=-3)
    question = set_aside(client)["question"]
    assert labels(question) == ["Kopi Contoh", "Roti Contoh", "Bukan belanja"]
    assert [item["kind"] for item in question["suggestions"]] == ["typed", "typed", "not_purchase"]


def test_earlier_purchases_are_offered_by_amount_recency_and_frequency(client, owner, credit):
    typed(client, owner, 150_000, name="Sabun Contoh", days=-10)
    typed(client, owner, 40_000, name="Ayam Contoh", days=-40)
    typed(client, owner, 47_000, name="Bensin Contoh", category="parkir", days=-60)
    typed(client, owner, 60_000, name="Bensin Contoh", category="parkir", days=-20)
    typed(client, owner, 900_000, name="Sepatu Contoh", days=-9)
    question = set_aside(client)["question"]
    assert labels(question) == ["Bensin Contoh", "Ayam Contoh", "Sabun Contoh", "Bukan belanja"]
    first = question["suggestions"][0]
    assert (first["kind"], first["category_name"], first["kakeibo"]) == ("earlier", "Parkir", "need")


def test_other_accounts_and_fees_are_no_purchases(client, owner, credit):
    typed(client, owner, account="bca")
    rows_sql("""INSERT INTO transactions (user_id, account_id, type, amount, name, date, source, review_status)
                VALUES (%s, %s, 'expense', 48000, 'Penyesuaian', %s, 'reconcile', 'reviewed')""", owner["user_id"], credit, TODAY)
    assert labels(set_aside(client)["question"]) == ["Bukan belanja"]


def test_the_question_speaks_the_owners_language(client, owner, credit):
    switch_account_language(owner["user_id"], "en")
    question = set_aside(client)["question"]
    assert question["prompt"].startswith("What was bought?") and labels(question) == ["Not a purchase"]
    assert question["prompt_code"] == "questions.set_aside.purchase" and question["prompt_params"] == {"account": "Paylater Contoh"}


# --- Typing, correcting and deleting purchases ------------------------------------------------------

def test_typing_the_purchase_afterwards_closes_the_question(client, owner, credit):
    result = set_aside(client)
    bought = typed(client, owner, hours=5)
    assert "question" not in result_of(client, result["event_id"]) and open_questions(client) == []
    assert links(owner) == [(bought, "match")] and len(purchases(owner)) == 1
    refused(client, result, reply(result["question"], text="bensin"), 409, "stale_question")
    assert len(purchases(owner)) == 1


def test_a_later_purchase_does_not_take_a_move_that_is_explained(client, owner, credit):
    first = typed(client, owner, hours=-1)
    set_aside(client)
    typed(client, owner, hours=3)
    assert links(owner) == [(first, "match")]


def test_correcting_or_deleting_a_matched_purchase_asks_again(client, owner, credit):
    bought = typed(client, owner, hours=-1)
    result = set_aside(client)
    assert open_questions(client) == []
    assert client.patch(f"/api/transactions/{bought}", json={"amount": 30_000}).status_code == 200
    assert [item["amount"] for item in open_questions(client)] == [48_000] and links(owner) == []
    assert client.patch(f"/api/transactions/{bought}", json={"amount": 48_000}).status_code == 200
    assert open_questions(client) == [] and links(owner) == [(bought, "match")]
    assert client.patch(f"/api/transactions/{bought}", json={"account_id": owner["bca"]}).status_code == 200
    assert len(open_questions(client)) == 1
    assert client.patch(f"/api/transactions/{bought}", json={"account_id": credit}).status_code == 200
    assert open_questions(client) == []
    assert client.delete(f"/api/transactions/{bought}").status_code == 200
    assert result_of(client, result["event_id"])["question"]["amount"] == 48_000


def test_losing_one_of_two_matched_purchases_frees_the_other(client, owner, credit):
    first, second = typed(client, owner, 30_000, hours=-2), typed(client, owner, 45_000, hours=-1)
    set_aside(client, 75_000)
    assert len(links(owner)) == 2
    client.delete(f"/api/transactions/{first}")
    assert links(owner) == [] and [item["amount"] for item in open_questions(client)] == [75_000]
    set_aside(client, 45_000, days=1)
    assert links(owner) == [(second, "match")]


def test_deleting_or_changing_the_move_follows(client, owner, credit):
    bought = typed(client, owner, hours=-1)
    result = set_aside(client)
    movement = result_movement(result)
    changed = client.patch(f"/api/movements/{movement}", json={
        "source_account_id": owner["main"], "target_account_id": owner["bills"], "amount": 60_000, "date": TODAY.isoformat()})
    assert changed.status_code == 200, changed.text
    assert [item["amount"] for item in open_questions(client)] == [60_000] and links(owner) == []
    # Money that went somewhere else after all was not set aside.
    client.patch(f"/api/movements/{movement}", json={
        "source_account_id": owner["main"], "target_account_id": owner["emergency"], "amount": 48_000, "date": TODAY.isoformat()})
    assert open_questions(client) == []
    assert client.delete(f"/api/movements/{movement}").status_code == 200
    assert rows_sql("SELECT * FROM set_aside_moves WHERE user_id = %s", owner["user_id"]) == []
    assert [str(row["id"]) for row in purchases(owner)] == [bought]


def result_movement(result):
    return rows_sql("SELECT movement_id FROM notification_events WHERE id = %s", result["event_id"])[0]["movement_id"]


@pytest.mark.parametrize("archived", ["credit", "bills", "jago"])
def test_archiving_closes_the_question_and_forgets_the_pocket(client, owner, credit, archived):
    result = set_aside(client)
    assert update(client, owner[archived], is_archived=True).status_code == 200
    assert open_questions(client) == [] and "question" not in result_of(client, result["event_id"])
    assert rows_sql("SELECT set_aside_account_id AS pocket FROM accounts WHERE id = %s", credit)[0]["pocket"] is None
    refused(client, result, reply(result["question"], text="bensin"), 409, "stale_question")


def test_two_purchases_saved_at_once_explain_two_moves_once_each(client, owner, credit):
    set_aside(client)
    set_aside(client, days=1)
    with ThreadPoolExecutor(2) as pool:
        bought = list(pool.map(lambda name: typed(client, owner, name=name, hours=2), ["Kopi Contoh", "Roti Contoh"]))
    assert open_questions(client) == [] and sorted(links(owner)) == sorted((item, "match") for item in bought)


# --- Answering --------------------------------------------------------------------------------------

def test_a_few_words_record_the_purchase_as_catat_would(client, owner, credit, monkeypatch):
    before = (balance(credit), balance(owner["bills"]), balance(owner["main"]))
    result = set_aside(client)
    provider = use_provider(monkeypatch, provider_with(model_result(owner, category="parkir", description="Bensin", kakeibo="need")))
    moved = (balance(credit), balance(owner["bills"]), balance(owner["main"]))
    body = respond(client, result, reply(result["question"], text="bensin"))
    [bought] = purchases(owner)
    assert (bought["name"], bought["amount"], str(bought["category_id"]), bought["kakeibo_type"]) == ("Bensin", 48_000, owner["parkir"], "need")
    assert (bought["source"], bought["review_status"], bought["date"]) == ("capture", "reviewed", TODAY)
    assert body["answer"]["status"] == "applied" and body["answer"]["transaction_id"] == str(bought["id"])
    assert "question" not in body["result"] and body["undo_token"] and links(owner) == [(str(bought["id"]), "answer")]
    assert moved == (before[0], before[1] + 48_000, before[2] - 48_000)
    assert balance(credit) == moved[0] - 48_000 and (balance(owner["bills"]), balance(owner["main"])) == moved[1:]
    provider.normalize_capture.assert_awaited_once()
    # It taught what "bensin" is, without changing where the owner usually pays for it.
    [memory] = rows_sql("SELECT * FROM merchant_memory WHERE user_id = %s", owner["user_id"])
    assert (memory["match_key"], str(memory["category_id"]), memory["account_id"]) == ("merchant:bensin", owner["parkir"], None)
    assert detail(client, bought["id"])["origin"] == {"kind": "capture", "text": "bensin"}


def test_a_known_word_needs_no_model_and_keeps_its_account(client, owner, credit, monkeypatch):
    rows_sql("""INSERT INTO merchant_memory (user_id, match_key, key_kind, display_merchant, notes, category_id, kakeibo_type, account_id, source)
                VALUES (%s, 'merchant:bensin', 'merchant', NULL, 'Bensin', %s, 'need', %s, 'owner')""",
             owner["user_id"], owner["parkir"], owner["cash"])
    result = set_aside(client)
    provider = use_provider(monkeypatch, provider_with())
    respond(client, result, reply(result["question"], text="bensin"))
    provider.normalize_capture.assert_not_awaited()
    assert str(purchases(owner)[0]["account_id"]) == credit
    assert str(rows_sql("SELECT account_id FROM merchant_memory WHERE user_id = %s", owner["user_id"])[0]["account_id"]) == owner["cash"]


def test_part_of_the_amount_keeps_asking_for_the_rest(client, owner, credit, monkeypatch):
    result = set_aside(client, 75_000)
    use_provider(monkeypatch, provider_with(model_result(owner, description="Bensin")))
    body = respond(client, result, reply(result["question"], text="bensin 30rb"))
    rest = body["result"]["question"]
    assert (rest["amount"], rest["moved_amount"]) == (45_000, 75_000) and rest["question_id"] != result["question"]["question_id"]
    assert rest["prompt"] == "Sisanya belanja apa? Rp45.000 di Paylater Contoh"
    refused(client, result, reply(result["question"], text="roti"), 409, "stale_question")
    # A corrected amount changes what is left; the rest typed by hand closes it.
    client.patch(f"/api/transactions/{body['answer']['transaction_id']}", json={"amount": 35_000})
    assert [item["amount"] for item in open_questions(client)] == [40_000]
    typed(client, owner, 40_000, hours=1)
    assert open_questions(client) == [] and sorted(kind for _, kind in links(owner)) == ["answer", "match"]


def test_the_rest_may_be_a_purchase_typed_already(client, owner, credit, monkeypatch):
    typed(client, owner, 45_000, hours=-1)
    result = set_aside(client, 75_000)
    use_provider(monkeypatch, provider_with(model_result(owner, description="Bensin")))
    respond(client, result, reply(result["question"], text="bensin 30rb"))
    assert open_questions(client) == [] and len(purchases(owner)) == 2


@pytest.mark.parametrize("text,status,code", [
    ("sepatu 90rb", 422, "set_aside_amount_too_large"), ("30rb", 422, "set_aside_answer_unclear"),
    ("kopi 20rb roti 30rb", 422, "set_aside_answer_unclear"), ("   ", 422, "invalid_purpose_answer"),
])
def test_answers_that_cannot_be_recorded_say_why(client, owner, credit, monkeypatch, text, status, code):
    result = set_aside(client, 75_000)
    provider = use_provider(monkeypatch, provider_with(model_result(owner)))
    refused(client, result, reply(result["question"], text=text), status, code)
    provider.normalize_capture.assert_not_awaited()
    assert purchases(owner) == [] and open_questions(client)[0]["question_id"] == result["question"]["question_id"]


def test_a_rounded_transfer_accepts_the_real_price(client, owner, credit, monkeypatch):
    result = set_aside(client, 48_000)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    respond(client, result, reply(result["question"], text="kopi 48.056"))
    assert purchases(owner)[0]["amount"] == 48_056 and open_questions(client) == []


def test_a_named_day_is_when_it_was_bought(client, owner, credit, monkeypatch):
    from zoneinfo import ZoneInfo

    result = set_aside(client)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    respond(client, result, reply(result["question"], text="kemarin kopi"))
    zone = ZoneInfo("Asia/Jakarta")
    [bought] = purchases(owner)
    assert bought["date"].astimezone(zone).date() == (datetime.now(zone) - timedelta(days=1)).date()
    assert (bought["time_basis"], bought["time_evidence"]) == ("parsed", "kemarin")


@pytest.mark.parametrize("failing", ["disabled", "timeout", "unsure"])
def test_without_a_usable_reading_the_words_are_kept_and_wait(client, owner, credit, monkeypatch, failing):
    result = set_aside(client)
    if failing == "timeout":
        use_provider(monkeypatch, provider_with(error=ProviderError("provider_timeout", transient=True)))
    elif failing == "unsure":
        use_provider(monkeypatch, provider_with(model_result(owner, confidence=0.3)))
    body = respond(client, result, reply(result["question"], text="kado ulang tahun"))
    [bought] = purchases(owner)
    assert (bought["name"], bought["category_id"], bought["review_status"]) == ("Kado ulang tahun", None, "needs_review")
    assert body["answer"]["status"] == "needs_review" and open_questions(client) == []
    groups = client.get("/api/review/queue").json()["groups"]
    assert [row["id"] for group in groups for row in group["transactions"]] == [str(bought["id"])]


def test_choosing_an_earlier_purchase_records_it_again(client, owner, credit):
    typed(client, owner, 50_000, name="Bensin Contoh", category="parkir", days=-30)
    result = set_aside(client)
    respond(client, result, reply(result["question"], suggestion=result["question"]["suggestions"][0]))
    bought = purchases(owner)[-1]
    assert (bought["name"], bought["amount"], str(bought["category_id"])) == ("Bensin Contoh", 48_000, owner["parkir"])
    assert (bought["classified_by"], bought["review_status"], bought["date"]) == ("owner", "reviewed", TODAY)
    assert open_questions(client) == []


def test_choosing_a_typed_purchase_links_it_and_changes_nothing(client, owner, credit):
    bought = typed(client, owner, 48_056, hours=-1)
    before = purchases(owner)
    result = set_aside(client)
    first = result["question"]["suggestions"][0]
    assert (first["label"], first["kind"], first["amount"]) == ("Kopi Contoh", "typed", 48_056)
    body = respond(client, result, reply(result["question"], suggestion=first))
    assert purchases(owner) == before and links(owner) == [(bought, "answer")] and open_questions(client) == []
    assert body["undo_token"]


def test_not_a_purchase_closes_only_this_move(client, owner, credit):
    result = set_aside(client)
    body = respond(client, result, reply(result["question"], suggestion=result["question"]["suggestions"][-1]))
    assert body["answer"] is None and "question" not in body["result"]
    assert open_questions(client) == [] and purchases(owner) == []
    # A purchase of the same amount typed later belongs to something else.
    typed(client, owner, hours=1)
    assert links(owner) == []
    assert "question" in set_aside(client, 52_000, days=1)


def test_an_offer_that_changed_is_never_recorded_as_something_else(client, owner, credit):
    bought = typed(client, owner, 48_056, hours=-1)
    result = set_aside(client)
    client.patch(f"/api/transactions/{bought}", json={"amount": 20_000})
    refused(client, result, reply(result["question"], suggestion=result["question"]["suggestions"][0]), 422, "unknown_suggestion")
    refused(client, result, {**reply(result["question"], text=None), "suggestion_id": "s1", "text": None}, 422, "unknown_suggestion")
    assert links(owner) == [] and len(open_questions(client)) == 1


# --- Repeats, undo and ownership --------------------------------------------------------------------

def test_a_repeated_answer_records_nothing_twice(client, owner, credit, monkeypatch):
    result = set_aside(client)
    provider = use_provider(monkeypatch, provider_with(model_result(owner)))
    body = reply(result["question"], text="kopi")
    first, again = respond(client, result, body), respond(client, result, body)
    assert again["answer"]["transaction_id"] == first["answer"]["transaction_id"] and again["undo_token"] is None
    refused(client, result, {**body, "text": "roti"}, 409, "purpose_answer_conflict")
    refused(client, result, reply(result["question"], text="kopi"), 409, "stale_question")
    provider.normalize_capture.assert_awaited_once()
    assert len(purchases(owner)) == 1


def test_two_answers_at_once_record_one_purchase(client, owner, credit, monkeypatch):
    result = set_aside(client)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    with ThreadPoolExecutor(2) as pool:
        statuses = sorted(pool.map(lambda text: answer(client, result["event_id"], reply(result["question"], text=text)).status_code,
                                   ["kopi", "roti"]))
    assert statuses == [200, 409] and len(purchases(owner)) == 1


def test_undo_takes_the_purchase_back_and_asks_again(client, owner, credit, monkeypatch):
    result = set_aside(client, 75_000)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    respond(client, result, reply(result["question"], text="bensin 30rb"))
    rest = open_questions(client)[0]
    before = (balance(credit), rows_sql("SELECT * FROM merchant_memory WHERE user_id = %s ORDER BY match_key", owner["user_id"]))
    body = reply(rest, text="roti tawar")
    token = respond(client, result, body)["undo_token"]
    assert open_questions(client) == [] and len(purchases(owner)) == 2
    undo(client, token)
    assert (balance(credit), rows_sql("SELECT * FROM merchant_memory WHERE user_id = %s ORDER BY match_key", owner["user_id"])) == before
    again = open_questions(client)[0]
    assert again["amount"] == 45_000 and again["question_id"] != rest["question_id"] and len(purchases(owner)) == 1
    # The phone may send the undone answer once more; it must not come back.
    refused(client, result, body, 409, "purpose_answer_undone")
    assert [row["status"] for row in rows_sql("SELECT status FROM text_captures WHERE user_id = %s ORDER BY created_at", owner["user_id"])] == ["recorded", "undone"]


@pytest.mark.parametrize("kind", ["typed", "not_purchase"])
def test_undo_of_a_choice_without_a_new_purchase(client, owner, credit, kind):
    typed(client, owner, 48_056, hours=-1)
    result = set_aside(client)
    chosen = next(item for item in result["question"]["suggestions"] if item["kind"] == kind)
    token = respond(client, result, reply(result["question"], suggestion=chosen))["undo_token"]
    before = purchases(owner)
    undo(client, token)
    assert len(open_questions(client)) == 1 and links(owner) == [] and purchases(owner) == before
    assert labels(open_questions(client)[0]) == ["Kopi Contoh", "Bukan belanja"]


def test_undo_is_refused_once_the_purchase_was_edited(client, owner, credit, monkeypatch):
    result = set_aside(client)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    body = respond(client, result, reply(result["question"], text="kopi"))
    client.patch(f"/api/transactions/{body['answer']['transaction_id']}", json={"name": "Kopi Susu"})
    response = client.post("/api/review/undo", json={"undo_token": body["undo_token"]})
    assert (response.status_code, response.json()["detail"]["code"]) == (409, "undo_conflict")
    assert len(purchases(owner)) == 1 and open_questions(client) == []


def test_deleting_the_answered_purchase_asks_again(client, owner, credit, monkeypatch):
    result = set_aside(client)
    use_provider(monkeypatch, provider_with(model_result(owner)))
    body = respond(client, result, reply(result["question"], text="kopi"))
    # Correcting the price afterwards is not a new question.
    client.patch(f"/api/transactions/{body['answer']['transaction_id']}", json={"amount": 40_000})
    assert open_questions(client) == []
    client.delete(f"/api/transactions/{body['answer']['transaction_id']}")
    assert [item["amount"] for item in open_questions(client)] == [48_000]


def test_another_owner_can_neither_answer_nor_separate(client, owner, credit):
    from app.main import app
    from app.services.auth import get_current_user

    bought = typed(client, owner, hours=-1)
    set_aside(client)
    result = set_aside(client, 52_000, days=1)
    stranger = str(uuid4())
    rows_sql("INSERT INTO users (id, username, password_hash, invite_code) VALUES (%s, %s, 'x', 'TEST')", stranger, f"lain_{stranger[:8]}")
    mine = app.dependency_overrides[get_current_user]
    app.dependency_overrides[get_current_user] = lambda: {"id": stranger, "username": "lain", "language": "id", "region": "ID"}
    try:
        refused(client, result, reply(result["question"], text="bensin"), 404, "event_not_found")
        assert client.delete(f"/api/transactions/{bought}/set-aside").status_code == 404
    finally:
        app.dependency_overrides[get_current_user] = mine
    assert len(purchases(owner)) == 1 and links(owner) == [(bought, "match")]
    rows_sql("DELETE FROM users WHERE id = %s", stranger)


# --- What the windows show --------------------------------------------------------------------------

def test_windows_show_the_link_and_a_wrong_match_can_be_separated(client, owner, credit):
    bought = typed(client, owner, hours=-1)
    result = set_aside(client)
    [leg] = rows_sql("SELECT id FROM transactions WHERE movement_id = %s AND movement_role = 'outbound'", result_movement(result))
    purchase = detail(client, bought)["set_aside"]
    assert purchase["role"] == "purchase" and purchase["move"]["id"] == str(leg["id"])
    assert (purchase["move"]["pocket_name"], purchase["move"]["amount"]) == ("Tagihan Contoh", 48_000)
    move = detail(client, leg["id"])["set_aside"]
    assert (move["role"], move["asks"], move["remaining"], [item["id"] for item in move["purchases"]]) == ("move", False, 0, [bought])

    assert client.delete(f"/api/transactions/{bought}/set-aside").status_code == 200
    assert detail(client, bought)["set_aside"] is None
    [question] = open_questions(client)
    # It asks again and does not link itself back, but the owner still can.
    assert labels(question) == ["Kopi Contoh", "Bukan belanja"] and links(owner) == []
    client.patch(f"/api/transactions/{bought}", json={"name": "Kopi Lain"})
    assert links(owner) == [] and detail(client, leg["id"])["set_aside"]["remaining"] == 48_000
    response = client.delete(f"/api/transactions/{bought}/set-aside")
    assert (response.status_code, response.json()["detail"]["code"]) == (404, "set_aside_link_not_found")


def test_ordinary_rows_show_no_link(client, owner, credit):
    assert detail(client, typed(client, owner, account="bca"))["set_aside"] is None


def test_logs_hold_codes_and_no_content(client, owner, credit, monkeypatch, caplog):
    import logging

    caplog.set_level(logging.DEBUG)
    result = set_aside(client)
    use_provider(monkeypatch, provider_with(model_result(owner, description="Kado Rahasia Contoh")))
    respond(client, result, reply(result["question"], text="kado rahasia contoh"))
    messages = [record.getMessage() for record in caplog.records if record.name.startswith("app.")]
    assert any("Set-aside answer applied kind=text classifier=ok" in message for message in messages)
    assert leaked(messages, {"kado rahasia", "48.000", "48000", "Paylater Contoh", *rendered_texts(result["question"])}) == []
