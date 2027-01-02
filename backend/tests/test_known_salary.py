"""The monthly salary is recorded without a question (record-known-salary).

All texts, names and amounts are synthetic.
"""
from dataclasses import replace
from datetime import date, timedelta
from uuid import uuid4

import pytest

from app.services.known_salary import (
    ALREADY_RECORDED, KNOWN, OTHER_AMOUNT, SalaryReceipt, decide_salary,
)
from signed_in import switch_account_language
from test_arrival_learning import arrive, rows_sql, undo
from test_ingestion_memory_and_purpose import (  # noqa: F401 - fixtures
    answer, bca, event_row, notification_owner, owner, result_of, tx_for,
)

DAY = date(2026, 11, 25)


def salary(amount="6,000,000.00", *, category="Salary", version="1.8.0", **kwargs):
    return bca(f"You received IDR {amount} at {category} category.", version=version, **kwargs)


def receipt(amount=6_000_000, day=DAY):
    return SalaryReceipt(amount=amount, day=day, category_id="salary", name="Gaji", merchant=None)


def decide(*, amount=6_000_000, days=30, alike=None, salary_days=None):
    alike = [receipt(), receipt(day=DAY - timedelta(days=30))] if alike is None else alike
    found = decide_salary(alike, salary_days or [item.day for item in alike] or [DAY], account_id="bank",
                          amount=amount, day=DAY + timedelta(days=days))
    return found.outcome if found else None


# --- The rule -------------------------------------------------------------------------------------

@pytest.mark.parametrize("amount,outcome", [
    (6_000_000, KNOWN), (6_050_000, KNOWN), (6_600_000, KNOWN), (5_400_000, KNOWN),
    (6_600_001, OTHER_AMOUNT), (5_399_999, OTHER_AMOUNT), (3_500_000, OTHER_AMOUNT),
])
def test_the_amount_may_differ_by_a_tenth(amount, outcome):
    assert decide(amount=amount) == outcome


@pytest.mark.parametrize("days,outcome", [
    (0, ALREADY_RECORDED), (9, ALREADY_RECORDED), (19, ALREADY_RECORDED), (20, KNOWN), (31, KNOWN), (62, KNOWN),
])
def test_twenty_days_must_have_passed(days, outcome):
    assert decide(days=days) == outcome


def test_an_arrival_delivered_late_is_asked_about():
    """Its period is not the running one, so a new cycle on its date needs the owner."""
    alike = [receipt(), receipt(day=DAY - timedelta(days=61))]
    assert decide(alike=alike, days=-30) is None
    assert decide(alike=alike, days=-5) == ALREADY_RECORDED


def test_a_salary_not_confirmed_yet_counts_as_recorded():
    assert decide(salary_days=[DAY + timedelta(days=29), DAY]) == ALREADY_RECORDED


@pytest.mark.parametrize("alike", [[], [receipt()]])
def test_one_confirmed_salary_is_not_enough(alike):
    assert decide(alike=alike) is None


# --- From the notification to the cycle ------------------------------------------------------------

@pytest.fixture
def employed(client, owner):  # noqa: F811
    """Two confirmed monthly salaries and a confirmed source."""
    category = str(uuid4())
    rows_sql("INSERT INTO categories (id, user_id, name, kind) VALUES (%s, %s, 'Gaji', 'income')", category, owner["user_id"])
    events = [paid(client, owner, category, salary(days=days)) for days in (-60, -30)]
    return {**owner, "gaji": category, "events": events}


def paid(client, owner, category, payload, *, source=True):
    """The owner files an arrival as salary and confirms it."""
    event = arrive(client, payload)["event_id"]
    transaction = str(tx_for(event)["id"])
    response = client.patch(f"/api/transactions/{transaction}", json={"category_id": category, "name": "Gaji"})
    assert response.status_code == 200, response.text
    if source:
        assert client.put("/api/salary/source", json={"transaction_id": transaction}).status_code == 200
    assert client.post("/api/salary/receipts", json={"transaction_id": transaction}).status_code == 200
    return event


def detected(client):
    return client.post("/api/salary/detect").json()


def receipt_ids(client):
    return [row["id"] for row in client.get("/api/salary/receipts").json()["receipts"]]


def cycle_start(client):
    return date.fromisoformat(client.get("/api/salary/cycle").json()["start"][:10])


def switch_off(patch):
    from app.services import known_salary

    patch.setattr(known_salary, "settings", replace(known_salary.settings, habit_auto_record_enabled=False))


def test_the_monthly_salary_is_recorded_and_starts_the_cycle(client, employed):
    payload = salary("6,050,000.00")
    result = arrive(client, payload)
    transaction = tx_for(result["event_id"])
    assert "question" not in result
    assert result["review_status"] == "reviewed"
    assert result["habit"] == {"label": "Dicatat otomatis: Gaji", "basis": "sama seperti 2 gaji sebelumnya"}
    assert (str(transaction["category_id"]), transaction["name"], transaction["classified_by"]) == (employed["gaji"], "Gaji", "habit")
    assert detected(client) == {"ok": True, "detected": 1, "review": 0}
    assert receipt_ids(client)[0] == str(transaction["id"])
    assert cycle_start(client) == transaction["date"].date()
    # The phone sends the same notification again: nothing is added.
    again = arrive(client, payload)
    assert again["event_id"] == result["event_id"]
    assert detected(client)["detected"] == 0
    assert len(receipt_ids(client)) == 3


@pytest.mark.parametrize("language,reason", [
    ("id", "jumlahnya beda dari gaji biasanya"), ("en", "not the usual salary amount"),
])
def test_an_allowance_of_another_amount_is_asked_about(client, employed, language, reason):
    switch_account_language(employed["user_id"], language)
    result = arrive(client, salary("3,500,000.00"))
    assert result["question"]["prompt"].endswith(f" · {reason}")
    assert "3.500.000" in result["question"]["prompt"] and "habit" not in result
    assert result["review_status"] == "needs_review"
    assert 1 <= len(result["question"]["suggestions"]) <= 5 and result["question"]["allows_text"] is True
    assert detected(client)["detected"] == 0 and len(receipt_ids(client)) == 2


@pytest.mark.parametrize("language,reason", [
    ("id", "gaji periode ini sudah tercatat 29 Agu"), ("en", "this period's salary is already recorded on 29 Aug"),
])
def test_an_allowance_of_the_same_amount_names_the_recorded_salary(client, employed, language, reason):
    switch_account_language(employed["user_id"], language)
    result = arrive(client, salary(days=-21))
    assert result["question"]["prompt"].endswith(f" · {reason}")
    assert detected(client)["detected"] == 0 and len(receipt_ids(client)) == 2


def test_two_arrivals_in_a_row_are_not_both_recorded(client, employed):
    """The first one is not confirmed yet when the second one arrives."""
    assert "question" not in arrive(client, salary())
    second = arrive(client, salary(hours=2))
    assert "gaji periode ini sudah tercatat" in second["question"]["prompt"]
    assert detected(client)["detected"] == 1


def test_an_unanswered_allowance_is_no_salary_even_under_the_source_name(client, owner):  # noqa: F811
    """With the bank's own wording as the source, the detection would otherwise confirm the allowance."""
    category = str(uuid4())
    rows_sql("INSERT INTO categories (id, user_id, name, kind) VALUES (%s, %s, 'Gaji', 'income')", category, owner["user_id"])
    for days in (-60, -30):
        event = arrive(client, salary(days=days))["event_id"]
        transaction = str(tx_for(event)["id"])
        assert client.patch(f"/api/transactions/{transaction}", json={"category_id": category}).status_code == 200
        assert client.put("/api/salary/source", json={"transaction_id": transaction}).status_code == 200
        assert client.post("/api/salary/receipts", json={"transaction_id": transaction}).status_code == 200
    allowance = arrive(client, salary("3,500,000.00", days=-9))
    assert detected(client)["detected"] == 0 and len(receipt_ids(client)) == 2
    # It does not stand in the way of the real salary nine days later.
    assert "question" not in arrive(client, salary())
    assert detected(client)["detected"] == 1
    assert str(tx_for(allowance["event_id"])["id"]) not in receipt_ids(client)


def test_a_raise_becomes_the_new_reference_after_one_answer(client, employed):
    result = arrive(client, salary("7,200,000.00"))
    paid_again = next(item for item in result["question"]["suggestions"] if item["label"] == "Gaji")
    response = answer(client, result["event_id"], {
        "question_id": result["question"]["question_id"], "reply_id": str(uuid4()), "suggestion_id": paid_again["id"]})
    assert response.status_code == 200, response.text
    assert detected(client)["detected"] == 1 and len(receipt_ids(client)) == 3
    assert "question" not in arrive(client, salary("7,200,000.00", days=30))


def test_without_enough_history_it_is_asked_as_before(client, owner):  # noqa: F811
    category = str(uuid4())
    rows_sql("INSERT INTO categories (id, user_id, name, kind) VALUES (%s, %s, 'Gaji', 'income')", category, owner["user_id"])
    paid(client, owner, category, salary(days=-60))
    assert " · " not in arrive(client, salary(days=-30))["question"]["prompt"]


def test_without_a_confirmed_source_it_is_asked_as_before(client, employed):
    rows_sql("DELETE FROM salary_sources WHERE user_id = %s", employed["user_id"])
    assert " · " not in arrive(client, salary())["question"]["prompt"]


def test_a_receipt_the_owner_took_back_does_not_count(client, employed):
    transaction = str(tx_for(employed["events"][0])["id"])
    assert client.delete(f"/api/salary/receipts/{transaction}").status_code == 200
    assert " · " not in arrive(client, salary())["question"]["prompt"]


def test_switched_off_it_is_asked_about(client, employed, monkeypatch):
    switch_off(monkeypatch)
    result = arrive(client, salary())
    assert " · " not in result["question"]["prompt"] and "habit" not in result


def test_a_bonus_wording_is_never_a_salary(client, employed):
    assert " · " not in arrive(client, salary(category="Bonus"))["question"]["prompt"]


def test_another_owners_salaries_do_not_count(client, employed):
    from app.db.pool import db_conn
    from app.services.known_salary import alike_receipts
    from app.services.salary_receipts import candidates

    payment = {"account_id": employed["bca"], "institution": "bca", "signature": "bca|income|salary"}
    with db_conn() as conn, conn.cursor() as cur:
        rows = candidates(conn, employed["user_id"])
        assert len(alike_receipts(cur, employed["user_id"], rows, **payment)) == 2
        assert alike_receipts(cur, str(uuid4()), rows, **payment) == []
        assert alike_receipts(cur, employed["user_id"], rows, **{**payment, "account_id": employed["jago"]}) == []
        assert alike_receipts(cur, employed["user_id"], rows, **{**payment, "signature": "bca|income|bonus"}) == []


def test_unreadable_salary_data_leaves_the_question(client, employed, monkeypatch, caplog):
    from app.services import known_salary

    def broken(*_args):
        raise RuntimeError("Rp6.000.000 on Bank Contoh")

    monkeypatch.setattr(known_salary, "candidates", broken)
    assert "question" in arrive(client, salary())
    assert "Known salary not read error=RuntimeError" in caplog.text
    assert "Bank Contoh" not in caplog.text


def test_changing_the_category_takes_the_cycle_back(client, employed):
    before = cycle_start(client)
    result = arrive(client, salary())
    transaction = tx_for(result["event_id"])
    path = f"/api/transactions/{transaction['id']}"
    assert detected(client)["detected"] == 1 and cycle_start(client) == transaction["date"].date()
    other = str(uuid4())
    rows_sql("INSERT INTO categories (id, user_id, name, kind) VALUES (%s, %s, 'Tunjangan', 'income')", other, employed["user_id"])
    [count] = rows_sql("SELECT COUNT(*) AS rows FROM transactions WHERE user_id = %s", employed["user_id"])
    assert client.patch(path, json={"category_id": other}).status_code == 200
    assert detected(client)["detected"] == 0
    assert cycle_start(client) == before and len(receipt_ids(client)) == 2
    assert [row["id"] for row in client.get("/api/salary/invalidated-detections").json()["detections"]] == [str(transaction["id"])]
    assert rows_sql("SELECT COUNT(*) AS rows FROM transactions WHERE user_id = %s", employed["user_id"]) == [count]
    # Back in the salary category it counts again.
    assert client.patch(path, json={"category_id": employed["gaji"]}).status_code == 200
    assert cycle_start(client) == transaction["date"].date()


def test_the_ledger_says_why_it_was_automatic(client, employed):
    transaction = str(tx_for(arrive(client, salary())["event_id"])["id"])
    row = client.get(f"/api/transactions/{transaction}").json()["transaction"]
    assert row["salary_basis"] == {"receipts": 2} and row["habit_basis"] is None
