"""Links follow every path that reclassifies a row, and undo brings them back (fix-money-integrity D7).
Synthetic data only."""
from uuid import uuid4

import pytest

from test_reimbursement_links import THIS_CYCLE, THIS_WINDOW, held, link, offsets, owner, reimbursement, row  # noqa: F401 - fixture


@pytest.fixture
def repaid(client, owner):
    """An expense of 100,000 repaid by 80,000, then by a second reimbursement that only fits partly."""
    expense = row(owner, "food", 100_000, THIS_CYCLE)
    first = reimbursement(owner, 80_000, THIS_CYCLE.replace(hour=11))
    second = reimbursement(owner, 60_000, THIS_CYCLE.replace(hour=12))
    link(client, first, [expense])
    link(client, second, [expense])
    assert held(expense) == {first: 80_000, second: 20_000}
    return {"expense": expense, "first": first, "second": second}


def execute(query, *params):
    from app.db.pool import db_conn

    with db_conn() as conn:
        result = conn.execute(query, params)
        rows = result.fetchall() if result.description else []
        conn.commit()
    return rows


def suggest(owner, transaction_id):
    return str(execute(
        """INSERT INTO transaction_suggestions (user_id, transaction_id, proposal_source, proposed_category_id,
               proposed_notes, reason, before_type, before_notes, before_category_id)
           VALUES (%s, %s, 'rule', %s, 'Ganti uang contoh', 'contoh', 'income', 'Ganti uang contoh', %s) RETURNING id""",
        owner["user_id"], transaction_id, owner["other_income"], owner["reimbursement"],
    )[0]["id"])


def in_transactions(client, owner, transaction_id):
    return client.post("/api/transactions/bulk", json={
        "action": "set_category", "transaction_ids": [transaction_id], "category_id": owner["other_income"]})


def in_review(client, owner, transaction_id):
    return client.post("/api/review/bulk", json={
        "action": "recategorise", "transaction_ids": [transaction_id], "category_id": owner["other_income"]})


def by_suggestion(client, owner, transaction_id):
    return client.post("/api/review/suggestions/accept", json={"suggestion_ids": [suggest(owner, transaction_id)]})


PATHS = [in_transactions, in_review, by_suggestion]


@pytest.mark.parametrize("move", PATHS)
def test_a_recategorised_reimbursement_loses_its_links_and_undo_restores_them(client, owner, repaid, move):
    moved = move(client, owner, repaid["first"])
    assert moved.status_code == 200, moved.text
    assert held(repaid["expense"]) == {repaid["second"]: 60_000}
    assert offsets(owner, *THIS_WINDOW).applied == 60_000

    undone = client.post("/api/review/undo", json={"undo_token": moved.json()["undo_token"]})
    assert undone.status_code == 200, undone.text
    assert held(repaid["expense"]) == {repaid["first"]: 80_000, repaid["second"]: 20_000}
    assert offsets(owner, *THIS_WINDOW).applied == 100_000


def test_a_single_edit_frees_the_room_for_the_other_reimbursement(client, owner, repaid):
    edited = client.patch(f"/api/transactions/{repaid['first']}", json={"category_id": owner["other_income"]})
    assert edited.status_code == 200, edited.text
    assert held(repaid["expense"]) == {repaid["second"]: 60_000}


def test_undo_does_not_link_an_expense_deleted_meanwhile(client, owner, repaid):
    moved = in_review(client, owner, repaid["first"])
    assert client.delete(f"/api/transactions/{repaid['expense']}").status_code == 200
    assert client.post("/api/review/undo", json={"undo_token": moved.json()["undo_token"]}).status_code == 200
    assert execute("SELECT 1 FROM reimbursement_links WHERE user_id = %s", owner["user_id"]) == []


def test_undo_into_an_ordinary_category_drops_links_made_since(client, owner):
    expense = row(owner, "food", 70_000, THIS_CYCLE)
    income = row(owner, "other_income", 50_000, THIS_CYCLE.replace(hour=11), tx_type="income")
    moved = client.post("/api/transactions/bulk", json={
        "action": "set_category", "transaction_ids": [income], "category_id": owner["reimbursement"]})
    link(client, income, [expense])
    assert held(expense) == {income: 50_000}
    assert client.post("/api/review/undo", json={"undo_token": moved.json()["undo_token"]}).status_code == 200
    assert held(expense) == {}


def test_a_move_between_expense_categories_keeps_the_links(client, owner, repaid):
    moved = client.post("/api/transactions/bulk", json={
        "action": "set_category", "transaction_ids": [repaid["expense"]], "category_id": owner["shopping"]})
    assert moved.status_code == 200, moved.text
    assert held(repaid["expense"]) == {repaid["first"]: 80_000, repaid["second"]: 20_000}


def test_a_purpose_answer_drops_and_restores_the_links(client, owner, repaid, monkeypatch):
    from app.services import purpose_questions

    monkeypatch.setattr(purpose_questions, "answer_values", lambda *_: ({"category_id": owner["other_income"]}, "reviewed"))
    question_id, event_id = str(uuid4()), str(uuid4())
    execute(
        """INSERT INTO notification_events (id, user_id, device_id, package_name, post_time, payload_hash,
               processing_state, transaction_id, result_key, result_snapshot)
           VALUES (%s, %s, 'synthetic', 'com.contoh', NOW(), %s, 'recorded', %s, 'contoh', '{}')""",
        event_id, owner["user_id"], uuid4().hex, repaid["first"],
    )
    monkeypatch.setattr(purpose_questions, "checked_question", lambda cur, event, answer: (
        {"question_id": question_id}, {"id": repaid["first"]}, None))
    result = purpose_questions.apply_answer(
        event_id, owner["user_id"], {"question_id": question_id, "reply_id": str(uuid4()), "suggestion_id": None, "text": "gaji contoh"}, None, None, None)
    assert held(repaid["expense"]) == {repaid["second"]: 60_000}
    assert client.post("/api/review/undo", json={"undo_token": result["undo_token"]}).status_code == 200
    assert held(repaid["expense"]) == {repaid["first"]: 80_000, repaid["second"]: 20_000}


def test_an_expense_converted_to_a_topup_loses_its_links(client, owner, repaid):
    product = str(execute(
        """INSERT INTO accounts (user_id, name, type, instrument_type, initial_balance)
           VALUES (%s, 'Reksa Contoh', 'investment', 'mutual_fund', 0) RETURNING id""", owner["user_id"])[0]["id"])
    converted = client.post("/api/investment-topups/from-transaction", json={
        "transaction_id": repaid["expense"], "target_account_id": product})
    assert converted.status_code == 200, converted.text
    assert held(repaid["expense"]) == {}
    assert client.post("/api/review/undo", json={"undo_token": converted.json()["undo_token"]}).status_code == 200
    assert held(repaid["expense"]) == {repaid["first"]: 80_000, repaid["second"]: 20_000}
