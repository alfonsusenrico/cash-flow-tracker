"""Where arriving money comes from, learned from the owner's completed moves (learn-arrival-sources).

All texts, names and amounts are synthetic.
"""
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from uuid import UUID, uuid4

import pytest

from app.services.arrival_sources import EXTERNAL, REPORTED, row_choice
from signed_in import switch_account_language
from test_ingestion_memory_and_purpose import (  # noqa: F401 - fixtures
    answer, at, bca, event_row, notification_owner, owner, result_of, tx_for,
)
from test_notification_processing_database import add_account, ingest, notification

GOPAY = "com.gojek.gopay"
VERSION = "1.8.0"


def deposit(amount="500,000.00", *, category="Cash Deposit", **kwargs):
    return bca(f"You received IDR {amount} at {category} category.", **{"version": VERSION, **kwargs})


def rows_sql(sql, *params):
    from app.db.pool import db_conn

    with db_conn() as conn:
        result = conn.execute(sql, params)
        return result.fetchall() if result.description else []


def arrive(client, payload):
    return ingest(client, payload)["results"][0]


def balance(account_id):
    [row] = rows_sql(
        """SELECT a.initial_balance + COALESCE(SUM(CASE WHEN t.type = 'income' THEN t.amount ELSE -t.amount END), 0) AS value
           FROM accounts a LEFT JOIN transactions t ON t.account_id = a.id WHERE a.id = %s GROUP BY a.id""", account_id)
    return int(row["value"])


def other_side(event_id):
    found = rows_sql(
        """SELECT other.* FROM notification_events n JOIN transactions arrived ON arrived.id = n.transaction_id
           JOIN transactions other ON other.movement_id = arrived.movement_id AND other.id <> arrived.id
           WHERE n.id = %s""", event_id)
    return found[0] if found else None


def complete_by_hand(client, owner, event_id, source_id):
    """The owner files the arrival as their own transfer in Tinjau and names where it came from."""
    transaction = str(tx_for(event_id)["id"])
    rows_sql("UPDATE transactions SET category_id = %s WHERE id = %s", owner["internal_in"], transaction)
    response = client.post("/api/movements/complete", json={"transaction_id": transaction, "source_account_id": source_id})
    assert response.status_code == 200, response.text
    return response.json()


def switch_automatic(patch, enabled):
    from app.services import arrival_sources

    patch.setattr(arrival_sources, "settings",
                  replace(arrival_sources.settings, pocket_learning_auto_record_enabled=enabled))


def teach(client, owner, source_ids, *, amount="100,000.00", start=0, category="Cash Deposit"):
    """One arrival a day, oldest first, each completed by the owner; none completes itself meanwhile."""
    with pytest.MonkeyPatch.context() as patch:
        switch_automatic(patch, False)
        for index, source_id in enumerate(source_ids):
            result = arrive(client, deposit(amount, days=start + index, category=category))
            complete_by_hand(client, owner, result["event_id"], source_id)


def reply(question, suggestion):
    return {"question_id": question["question_id"], "reply_id": str(uuid4()), "suggestion_id": suggestion["id"]}


def labels(question):
    return [item["label"] for item in question["suggestions"]]


def undo(client, token):
    response = client.post("/api/review/undo", json={"undo_token": token})
    assert response.status_code == 200, response.text
    return response.json()


@pytest.fixture
def cash(owner):
    return add_account(owner, "cash", "Dompet Contoh", "cash")


@pytest.fixture
def automatic_off(monkeypatch):
    switch_automatic(monkeypatch, False)


# --- What one arrival teaches ---------------------------------------------------------------------

@pytest.mark.parametrize("row,choice", [
    ({"source_account_id": "cash", "source_reported": False, "interpretation": {}}, ("cash", 1)),
    ({"source_account_id": "cash", "source_reported": False, "interpretation": None}, ("cash", 1)),
    ({"source_account_id": "cash", "source_reported": True, "interpretation": {}}, (REPORTED, 1)),
    ({"source_account_id": "cash", "source_reported": False, "interpretation": {"arrival_habit": {"account_id": "cash"}}}, None),
    ({"source_account_id": "main", "source_reported": False, "interpretation": {"arrival_habit": {"account_id": "cash"}}}, ("main", 2)),
    ({"source_account_id": None, "source_reported": False, "interpretation": {"arrival_habit": {"account_id": "cash"}}}, (EXTERNAL, 2)),
    ({"source_account_id": None, "source_reported": False, "interpretation": {"arrival_answer": "external"}}, (EXTERNAL, 1)),
    ({"source_account_id": None, "source_reported": False, "interpretation": {}}, None),
])
def test_what_one_arrival_teaches(row, choice):
    assert row_choice(row) == choice


# --- Completing itself ----------------------------------------------------------------------------

def test_a_third_cash_deposit_completes_itself(client, owner, cash):
    teach(client, owner, [cash, cash])
    before = (balance(cash), balance(owner["bca"]))
    result = arrive(client, deposit("500,000.00", days=3))
    assert (result["type"], result["status"]) == ("internal_movement", "recorded") and "question" not in result
    assert result["pocket_habit"] == {"label": "Asal dari kebiasaan: Dompet Contoh", "basis": "2 dari 2 pilihan sebelumnya"}
    arrived, sent = tx_for(result["event_id"]), other_side(result["event_id"])
    assert (str(sent["account_id"]), sent["type"], sent["amount"]) == (cash, "expense", 500_000)
    assert arrived["name"] == sent["name"] == "Pindah saldo ke BCA Harian"
    assert (arrived["classified_by"], arrived["review_status"], sent["review_status"]) == ("habit", "reviewed", "reviewed")
    assert (balance(cash), balance(owner["bca"])) == (before[0] - 500_000, before[1] + 500_000)
    assert client.get("/api/review/summary").json()["attention"] == 0


def test_both_rows_of_the_move_name_their_basis_until_the_source_changes(client, owner, cash):
    teach(client, owner, [cash, cash])
    event_id = arrive(client, deposit(days=3))["event_id"]
    for row in (tx_for(event_id), other_side(event_id)):
        detail = client.get(f"/api/transactions/{row['id']}").json()
        detail = detail.get("transaction", detail)
        assert detail["arrival_basis"] == {"agreeing": 2, "support": 2}
    sent = str(other_side(event_id)["id"])
    rows_sql("UPDATE transactions SET account_id = %s WHERE id = %s", owner["main"], sent)
    detail = client.get(f"/api/transactions/{sent}").json()
    assert detail.get("transaction", detail)["arrival_basis"] is None
    assert "pocket_habit" not in result_of(client, event_id)


def test_an_english_account_reads_the_basis_in_english(client, owner, cash):
    teach(client, owner, [cash, cash])
    switch_account_language(owner["user_id"], "en")
    result = arrive(client, deposit(days=3))
    assert result["pocket_habit"] == {"label": "Source from a habit: Dompet Contoh", "basis": "2 of 2 earlier choices"}


def test_another_kind_of_arrival_or_account_is_recorded_as_before(client, owner, cash):
    teach(client, owner, [cash, cash])
    salary = arrive(client, deposit(days=3, category="Salary"))
    assert salary["type"] == "income" and salary["question"]["prompt"].startswith("Apa ini?")
    assert salary["question"]["allows_text"] is True


def test_another_owners_moves_teach_nothing(client, owner, cash):
    teach(client, owner, [cash, cash])
    stranger = str(uuid4())
    rows_sql("INSERT INTO users (id, username, name, password_hash, invite_code, language) VALUES (%s, %s, 'X', 'synthetic', 'TEST', 'id')",
             stranger, f"stranger_{uuid4().hex}")
    try:
        from app.db.pool import db_conn
        from app.services.arrival_sources import arrival_rows

        with db_conn() as conn, conn.cursor() as cur:
            assert len(arrival_rows(cur, owner["user_id"])) == 2
            assert arrival_rows(cur, stranger) == []
    finally:
        rows_sql("DELETE FROM users WHERE id = %s", stranger)


def test_a_side_typed_before_the_notification_is_linked(client, owner, cash):
    teach(client, owner, [cash, cash])
    moment = at(deposit(days=3), hours=-5)["post_time"]
    rows_sql("UPDATE accounts SET initial_balance = 700000 WHERE id = %s", cash)  # 0 after this side
    rows_sql("""INSERT INTO transactions (user_id, account_id, category_id, type, amount, name, date, source, review_status)
                VALUES (%s, %s, %s, 'expense', 500000, 'Setor ke bank', %s, 'manual', 'reviewed')""",
             owner["user_id"], cash, owner["internal_out"], moment)
    assert balance(cash) == 0
    count = len(rows_sql("SELECT id FROM transactions WHERE user_id = %s", owner["user_id"]))
    result = arrive(client, deposit(days=3))
    assert result["type"] == "internal_movement" and "question" not in result
    assert len(rows_sql("SELECT id FROM transactions WHERE user_id = %s", owner["user_id"])) == count + 1
    assert balance(cash) == 0


def test_a_side_typed_on_another_account_makes_it_ask(client, owner, cash):
    teach(client, owner, [cash, cash])
    moment = at(deposit(days=3), hours=-5)["post_time"]
    rows_sql("""INSERT INTO transactions (user_id, account_id, category_id, type, amount, name, date, source, review_status)
                VALUES (%s, %s, %s, 'expense', 500000, 'Setor ke bank', %s, 'manual', 'reviewed')""",
             owner["user_id"], owner["gopay"], owner["internal_out"], moment)
    question = arrive(client, deposit(days=3))["question"]
    assert labels(question)[:2] == ["Dompet Contoh", "GoPay"]


def add_shopping(owner, account_id, days):
    """A purchase of the same amount, hours before the deposit: it may or may not be the other side."""
    rows_sql("UPDATE accounts SET initial_balance = 5000000 WHERE id = %s", account_id)
    rows_sql("""INSERT INTO transactions (user_id, account_id, category_id, type, amount, name, date, source, review_status)
                VALUES (%s, %s, %s, 'expense', 500000, 'Belanja Contoh', %s, 'manual', 'reviewed')""",
             owner["user_id"], account_id, owner["belanja"], at(deposit(days=days), hours=-5)["post_time"])


def test_an_unclear_row_on_the_source_leaves_the_arrival_in_tinjau(client, owner, cash):
    teach(client, owner, [cash, cash])
    add_shopping(owner, cash, 3)
    result = arrive(client, deposit(days=3))
    assert result["type"] == "income" and "pocket_habit" not in result
    queue = client.get("/api/review/queue").json()
    assert [item["id"] for item in queue["awaiting"]] == [str(tx_for(result["event_id"])["id"])]
    assert event_row(result["event_id"])["interpretation"].get("arrival_habit") is None


def test_a_late_report_of_the_source_confirms_the_move(client, owner):
    teach(client, owner, [owner["gopay"], owner["gopay"]])
    result = arrive(client, deposit("500,000.00", days=3))
    assert str(other_side(result["event_id"])["account_id"]) == owner["gopay"]
    count = len(rows_sql("SELECT id FROM transactions WHERE user_id = %s", owner["user_id"]))
    late = arrive(client, at(notification("Rp500.000 udah dikirim ke BCA Raka Purnama.", GOPAY), days=3, hours=0, version=VERSION))
    assert late["status"] == "recorded", late
    assert len(rows_sql("SELECT id FROM transactions WHERE user_id = %s", owner["user_id"])) == count
    assert str(event_row(late["event_id"])["movement_id"]) == str(event_row(result["event_id"])["movement_id"])


def test_two_deposits_at_once_never_overdraw_the_source(client, owner, cash):
    teach(client, owner, [cash, cash])
    rows_sql("UPDATE accounts SET initial_balance = 800000 WHERE id = %s", cash)  # 600.000 left
    payloads = [deposit("500,000.00", days=3), deposit("500,000.00", days=3, hours=2)]
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(lambda payload: arrive(client, payload), payloads))
    results = [result_of(client, result["event_id"]) for result in results]
    assert sorted(result["type"] for result in results) == ["income", "internal_movement"]
    assert balance(cash) == 100_000


# --- Asking ---------------------------------------------------------------------------------------

def test_too_little_money_in_the_source_asks(client, owner, cash):
    teach(client, owner, [cash, cash])
    rows_sql("UPDATE accounts SET initial_balance = 400000 WHERE id = %s", cash)  # 200.000 left
    result = arrive(client, deposit("500,000.00", days=3))
    question = result["question"]
    assert result["type"] == "income" and other_side(result["event_id"]) is None
    assert question["prompt"] == "Dari mana uang ini? Rp500.000 masuk ke BCA Harian"
    assert question["suggestions"][0]["label"] == "Dompet Contoh"
    assert question["suggestions"][0]["basis"] == {"agreeing": 2, "support": 2}
    assert labels(question)[-1] == "Bukan dari akun saya"


def test_mixed_sources_ask_with_the_most_used_first(client, owner):
    teach(client, owner, [owner["main"]] * 3 + [owner["emergency"]] * 2)
    question = arrive(client, deposit("500,000.00", days=8))["question"]
    assert labels(question)[:2] == ["Bank Jago · Kantong Utama", "Bank Jago · Dana Darurat"]
    assert question["allows_text"] is False and len(question["suggestions"]) <= 5


def test_switched_off_asks_with_the_learned_source_first(client, owner, cash, automatic_off):
    teach(client, owner, [cash, cash])
    question = arrive(client, deposit(days=3))["question"]
    assert labels(question)[0] == "Dompet Contoh"


def test_one_exception_does_not_end_a_habit_but_a_correction_asks_again(client, owner, cash):
    teach(client, owner, [cash] * 5 + [owner["main"]], amount="50,000.00")
    first = arrive(client, deposit("60,000.00", days=10))
    assert first["type"] == "internal_movement"
    rows_sql("UPDATE transactions SET account_id = %s WHERE id = %s", owner["main"], str(other_side(first["event_id"])["id"]))
    second = arrive(client, deposit("60,000.00", days=11))
    assert second["type"] == "income" and labels(second["question"])[0] == "Dompet Contoh"


def test_an_archived_source_is_no_longer_offered(client, owner, cash):
    teach(client, owner, [cash, cash])
    rows_sql("UPDATE accounts SET is_archived = TRUE WHERE id = %s", cash)
    result = arrive(client, deposit(days=3))
    assert result["type"] == "income" and result["question"]["prompt"].startswith("Apa ini?")


def companion_refusal(result):
    """Why companions 1.8.0 to 2.4.10 would refuse the question: the checks of `PurposeQuestions.inspect`."""
    question, suggestions = result["question"], result["question"]["suggestions"]
    checks = {
        "open": result["review_status"] != "reviewed" and result["status"] == "recorded",
        "type": question["type"] == "purpose" and result["type"] in {"expense", "income"},
        "transaction": question["transaction_id"] == result["transaction_id"]
        and (question["direction"], question["amount"], question["currency"]) == (result["type"], result["amount"], "IDR"),
        "id": str(UUID(question["question_id"])) == question["question_id"],
        "prompt": 1 <= len(question["prompt"].strip()) <= 500,
        "text": question["allows_text"] is False,
        "suggestions": 1 <= len(suggestions) <= 5 and len({item["id"] for item in suggestions}) == len(suggestions)
        and all(re.fullmatch(r"[A-Za-z0-9_-]{1,16}", item["id"]) and 1 <= len(item["label"].strip()) <= 160
                for item in suggestions),
    }
    return [name for name, passed in checks.items() if not passed]


@pytest.mark.parametrize("version", ["1.8.0", "2.4.10"])
def test_installed_companions_accept_the_question(client, owner, cash, automatic_off, version):
    teach(client, owner, [cash, cash])
    assert companion_refusal(arrive(client, deposit(days=3, version=version))) == []


# --- Answers --------------------------------------------------------------------------------------

@pytest.fixture
def asked(client, owner, cash, automatic_off):
    """An open source question: two earlier deposits came from "Dompet Contoh"."""
    teach(client, owner, [cash, cash])
    result = arrive(client, deposit("500,000.00", days=3))
    return result["event_id"], result["question"]


def test_one_tap_completes_the_move_and_undo_restores_both(client, owner, cash, asked):
    event_id, question = asked
    before = (balance(cash), balance(owner["bca"]))
    body = reply(question, question["suggestions"][0])
    accepted = answer(client, event_id, body)
    assert accepted.status_code == 200, accepted.text
    data = accepted.json()
    assert data["result"]["type"] == "internal_movement" and data["answer"]["status"] == "applied"
    assert str(other_side(event_id)["account_id"]) == cash
    assert (balance(cash), balance(owner["bca"])) == (before[0] - 500_000, before[1])
    # The same reply again changes nothing.
    again = answer(client, event_id, body)
    assert again.status_code == 200 and balance(cash) == before[0] - 500_000
    undone = undo(client, data["undo_token"])
    assert len(undone["removed_transaction_ids"]) == 1 and other_side(event_id) is None
    assert balance(cash) == before[0]
    assert result_of(client, event_id)["question"]["question_id"] == question["question_id"]


def test_a_tap_that_could_mean_an_existing_row_waits_in_tinjau(client, owner, cash, asked):
    event_id, question = asked
    add_shopping(owner, cash, 3)
    accepted = answer(client, event_id, reply(question, question["suggestions"][0])).json()
    assert accepted["answer"]["status"] == "needs_review" and "question" not in accepted["result"]
    assert [item["id"] for item in client.get("/api/review/queue").json()["awaiting"]] == [question["transaction_id"]]
    undo(client, accepted["undo_token"])
    assert result_of(client, event_id)["question"]["question_id"] == question["question_id"]


def test_an_own_transfer_that_is_not_from_my_accounts_stays_in_tinjau(client, owner, cash, automatic_off):
    def transfer(days):
        return bca("You received IDR 500,000.00 from RAKA PURNAMA at Account Transfer category.", days=days, version=VERSION)

    complete_by_hand(client, owner, arrive(client, transfer(0))["event_id"], cash)
    result = arrive(client, transfer(1))
    question = result["question"]
    assert labels(question)[0] == "Dompet Contoh"
    accepted = answer(client, result["event_id"], reply(question, question["suggestions"][-1])).json()
    assert "question" not in accepted["result"]
    assert [item["id"] for item in client.get("/api/review/queue").json()["awaiting"]] == [result["transaction_id"]]


def test_not_my_money_asks_what_it_was(client, owner, cash, asked):
    event_id, question = asked
    accepted = answer(client, event_id, reply(question, question["suggestions"][-1])).json()
    follow_up = accepted["result"]["question"]
    assert follow_up["prompt"] == "Apa ini? Rp500.000 masuk ke BCA Harian" and follow_up["allows_text"] is True
    assert follow_up["question_id"] != question["question_id"] and accepted["answer"]["status"] == "needs_review"
    assert not [item for item in follow_up["suggestions"] if (item["category_id"] or "") == owner["internal_in"]]
    assert other_side(event_id) is None and balance(cash) == 1_000_000 - 200_000
    undo(client, accepted["undo_token"])
    assert result_of(client, event_id)["question"]["question_id"] == question["question_id"]
    assert "arrival_answer" not in event_row(event_id)["interpretation"]


def test_not_my_money_counts_as_a_choice(client, owner, cash, asked, monkeypatch):
    event_id, question = asked
    answer(client, event_id, reply(question, question["suggestions"][-1]))
    switch_automatic(monkeypatch, True)
    following = arrive(client, deposit("500,000.00", days=4))
    assert following["type"] == "income" and labels(following["question"])[0] == "Dompet Contoh"
    assert following["question"]["suggestions"][0]["basis"] == {"agreeing": 2, "support": 3}


def test_an_account_archived_meanwhile_is_refused(client, owner, cash, asked):
    event_id, question = asked
    rows_sql("UPDATE accounts SET is_archived = TRUE WHERE id = %s", cash)
    before = event_row(event_id)
    refused = answer(client, event_id, reply(question, question["suggestions"][0]))
    assert refused.status_code == 422 and refused.json()["detail"]["code"] == "source_account_unavailable"
    assert "akun lain" in refused.json()["detail"]["message"]
    after = event_row(event_id)
    assert (after["active_question"], after["movement_id"]) == (before["active_question"], None)
    # Tinjau still takes any other account of the owner's for it.
    response = client.post("/api/movements/complete", json={
        "transaction_id": question["transaction_id"], "source_account_id": owner["gopay"]})
    assert response.status_code == 200, response.text
    assert str(other_side(event_id)["account_id"]) == owner["gopay"] and event_row(event_id)["active_question"] is None


def test_typed_text_is_refused(client, owner, asked):
    event_id, question = asked
    body = {"question_id": question["question_id"], "reply_id": str(uuid4()), "text": "Dompet Contoh"}
    refused = answer(client, event_id, body)
    assert refused.status_code == 422 and refused.json()["detail"]["code"] == "invalid_purpose_answer"


def test_a_row_without_the_question_still_needs_to_be_a_transfer(client, owner, cash):
    event_id = arrive(client, deposit())["event_id"]
    response = client.post("/api/movements/complete", json={
        "transaction_id": str(tx_for(event_id)["id"]), "source_account_id": cash})
    assert response.status_code == 422 and response.json()["detail"]["code"] == "not_awaiting_counterpart"


# --- Waiting, failures and the list ----------------------------------------------------------------

def test_arrivals_the_other_app_reports_wait_for_it(client, owner):
    for day in range(2):
        arrive(client, at(notification("Rp100.000 udah dikirim ke BCA Raka Purnama.", GOPAY), days=day, version=VERSION))
        arrived = arrive(client, deposit("100,000.00", days=day))
        sent = rows_sql("SELECT id FROM transactions WHERE user_id = %s AND account_id = %s AND movement_id IS NULL",
                        owner["user_id"], owner["gopay"])
        if sent:
            transaction = str(tx_for(arrived["event_id"])["id"])
            rows_sql("UPDATE transactions SET category_id = %s WHERE id = %s", owner["internal_in"], transaction)
            rows_sql("UPDATE transactions SET category_id = %s WHERE id = %s", owner["internal_out"], str(sent[0]["id"]))
            linked = client.post("/api/movements/complete", json={"transaction_id": transaction,
                                                                  "source_account_id": owner["gopay"]})
            assert linked.status_code == 200 and linked.json()["linked_transaction_id"], linked.text
    result = arrive(client, deposit("150,000.00", days=3))
    assert result["type"] == "income" and "question" not in result and other_side(result["event_id"]) is None
    assert [item["id"] for item in client.get("/api/review/queue").json()["awaiting"]] == [result["transaction_id"]]


def test_a_failure_records_the_arrival_as_before(client, owner, cash, monkeypatch, caplog):
    from app.services import arrival_sources

    teach(client, owner, [cash, cash])

    def broken(*_args, **_kwargs):
        raise RuntimeError("Dompet Contoh 500000")

    monkeypatch.setattr(arrival_sources, "decide_arrival", broken)
    result = arrive(client, deposit("500,000.00", days=3))
    assert result["type"] == "income" and result["question"]["prompt"].startswith("Apa ini?")
    assert "Arrival source not learned error=RuntimeError" in caplog.text and "Dompet Contoh" not in caplog.text


def test_habits_list_the_learned_source(client, owner, cash):
    assert client.get("/api/habits").json()["arrivals"] == []
    teach(client, owner, [cash])
    [entry] = client.get("/api/habits").json()["arrivals"]
    assert (entry["state"], entry["agreeing"], entry["confirmations"]) == ("learning", 1, 1)
    teach(client, owner, [cash], start=1)
    [entry] = client.get("/api/habits").json()["arrivals"]
    assert entry["label"] == "Cash deposit" and entry["key"].startswith("a_")
    assert entry["account"] == {"id": owner["bca"], "name": "BCA Harian"}
    assert entry["source_account"] == {"id": cash, "name": "Dompet Contoh"}
    assert (entry["state"], entry["agreeing"], entry["confirmations"]) == ("ready", 2, 2)
    teach(client, owner, [owner["gopay"]], start=2)
    [entry] = client.get("/api/habits").json()["arrivals"]
    assert (entry["state"], entry["agreeing"], entry["confirmations"]) == ("conflicting", 2, 3)


def test_the_replay_prints_counts_only(client, owner, cash, capsys):
    from importlib.util import module_from_spec, spec_from_file_location
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "scripts" / "verify" / "arrival_replay.py"
    spec = spec_from_file_location("arrival_replay", path)
    script = module_from_spec(spec)
    spec.loader.exec_module(script)
    teach(client, owner, [cash, cash, cash, owner["gopay"], cash])
    script.main(owner["user_id"])
    printed = capsys.readouterr().out.splitlines()
    assert printed == ["arrivals: 5", "as before: 1", "waits: 0", "asks: 2", "first suggestion right: 2",
                       "completes: 2", "right: 1", "wrong: 1"]
