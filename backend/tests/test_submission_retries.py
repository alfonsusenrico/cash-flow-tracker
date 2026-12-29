"""A repeated request returns its first result, and a reused key is refused (fix-money-integrity D9).
Synthetic data only."""
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from test_investment_trade_reversal import cash_balance, execute, fetch, owner, position  # noqa: F401 - fixture

CASH = 10_000_000


def expense(owner, key, **fields):
    return {"type": "expense", "account_id": owner["cash"], "amount": 45_000, "name": "Belanja contoh",
            "date": "2026-11-02T03:00:00Z", "idempotency_key": key, **fields}


def purchase(owner, key, units=100, price=1_000, **fields):
    return {"type": "expense", "account_id": owner["cash"], "target_account_id": owner["stock"],
            "amount": units * price, "investment_action": "buy", "units": units, "price_per_unit": price,
            "date": "2026-11-02T03:00:00Z", "idempotency_key": key, **fields}


def sale(owner, key, units=40, price=1_500):
    return {"type": "income", "account_id": owner["stock"], "target_account_id": owner["cash"],
            "amount": units * price, "investment_action": "sell", "units": units, "price_per_unit": price,
            "idempotency_key": key}


def movement(owner, key, amount=50_000, **fields):
    return {"source_account_id": owner["cash"], "target_account_id": owner["savings"], "amount": amount,
            "date": "2026-11-02T03:00:00Z", "idempotency_key": key, **fields}


def send(client, path, body, status=200):
    response = client.post(f"/api/{path}", json=body)
    assert response.status_code == status, response.text
    return response.json()


def mismatch(client, path, body):
    assert send(client, path, body, status=409)["detail"]["code"] == "idempotency_mismatch"


def row_count(owner):
    return fetch("SELECT COUNT(*) AS n FROM transactions WHERE user_id = %s", owner["user_id"])[0]["n"]


@pytest.mark.parametrize("change", [
    {"amount": 54_000}, {"type": "income"}, {"name": "Lainnya"}, {"date": "2026-11-03T03:00:00Z"},
])
def test_a_key_reused_for_another_expense_is_refused(client, owner, change):
    key = f"coba-{uuid4().hex}"
    send(client, "transactions", expense(owner, key))
    mismatch(client, "transactions", expense(owner, key, **change))
    assert (row_count(owner), cash_balance(owner)) == (1, CASH - 45_000)


def test_a_repeat_survives_an_owner_edit_and_another_time_zone(client, owner):
    key = f"coba-{uuid4().hex}"
    first = send(client, "transactions", expense(owner, key))
    edited = client.patch(f"/api/transactions/{first['transaction_id']}", json={"name": "Nama pemilik", "amount": 46_000})
    assert edited.status_code == 200, edited.text
    again = send(client, "transactions", expense(owner, key, date="2026-11-02T10:00:00+07:00"))
    assert (again["transaction_id"], again["idempotent"], again["amount"]) == (first["transaction_id"], True, 46_000)
    assert fetch("SELECT name FROM transactions WHERE id = %s", first["transaction_id"])[0]["name"] == "Nama pemilik"


def test_a_repeated_purchase_and_sale_change_the_position_once(client, owner):
    bought = send(client, "transactions", purchase(owner, "beli-contoh"))
    again = send(client, "transactions", purchase(owner, "beli-contoh"))
    assert again["idempotent"] is True
    for field in ("transaction_id", "movement_id", "expense_transaction_id", "income_transaction_id"):
        assert again[field] == bought[field]
    sold = send(client, "transactions", sale(owner, "jual-contoh"))
    resold = send(client, "transactions", sale(owner, "jual-contoh"))
    assert (resold["movement_id"], resold["type"], resold["amount"]) == (sold["movement_id"], "income", 60_000)
    assert (position(owner)[0], cash_balance(owner), row_count(owner)) == (60, CASH - 100_000 + 60_000, 4)


def test_a_trade_key_reused_for_anything_else_is_refused(client, owner):
    send(client, "transactions", purchase(owner, "kunci-contoh"))
    mismatch(client, "transactions", purchase(owner, "kunci-contoh", units=200))
    mismatch(client, "transactions", purchase(owner, "kunci-contoh", units=50, price=2_000))
    mismatch(client, "transactions", sale(owner, "kunci-contoh"))
    mismatch(client, "transactions", expense(owner, "kunci-contoh", amount=100_000))
    mismatch(client, "movements", movement(owner, "kunci-contoh", amount=100_000))
    assert (position(owner)[0], row_count(owner)) == (100, 2)


def test_a_trade_does_not_answer_with_a_movement_of_the_same_key(client, owner):
    send(client, "movements", movement(owner, "kunci-contoh", amount=100_000))
    mismatch(client, "transactions", purchase(owner, "kunci-contoh"))
    assert position(owner)[0] is None


def test_a_trade_does_not_answer_with_a_split_movement(client, owner):
    moved = send(client, "movements", movement(owner, "kunci-contoh", amount=100_000))
    assert client.post(f"/api/movements/{moved['movement_id']}/split").status_code == 200
    mismatch(client, "transactions", purchase(owner, "kunci-contoh"))


@pytest.mark.parametrize("length", [58, 59, 61, 64])
def test_a_movement_key_of_any_length_is_recognised(client, owner, length):
    key = "k" * length
    first = send(client, "movements", movement(owner, key))
    again = send(client, "movements", movement(owner, key))
    assert (again["movement_id"], again["idempotent"]) == (first["movement_id"], True)
    assert again["income_transaction_id"] == first["income_transaction_id"]
    assert row_count(owner) == 2


def test_movement_keys_that_differ_at_the_end_are_two_movements(client, owner):
    send(client, "movements", movement(owner, "k" * 63 + "a", amount=10_000))
    send(client, "movements", movement(owner, "k" * 63 + "b", amount=20_000))
    assert cash_balance(owner) == CASH - 30_000


def test_a_movement_key_reused_for_another_amount_is_refused(client, owner):
    send(client, "movements", movement(owner, "pindah-contoh"))
    mismatch(client, "movements", movement(owner, "pindah-contoh", amount=51_000))
    mismatch(client, "movements", movement(owner, "pindah-contoh", target_account_id=owner["stock"]))
    assert row_count(owner) == 2


def test_a_movement_repeat_succeeds_after_its_account_was_archived(client, owner):
    first = send(client, "movements", movement(owner, "pindah-contoh"))
    execute("UPDATE accounts SET is_archived = TRUE WHERE id = %s", owner["savings"])
    assert send(client, "movements", movement(owner, "pindah-contoh"))["movement_id"] == first["movement_id"]


def test_rows_recorded_before_fingerprints_are_compared_by_amount_and_kind(client, owner):
    plain = send(client, "transactions", expense(owner, "lama-contoh"))
    traded = send(client, "transactions", purchase(owner, "beli-lama"))
    moved = send(client, "movements", movement(owner, "pindah-lama"))
    execute("UPDATE transactions SET request_fingerprint = NULL WHERE user_id = %s", owner["user_id"])
    execute("DELETE FROM investment_trades WHERE user_id = %s", owner["user_id"])
    assert send(client, "transactions", expense(owner, "lama-contoh", name="Lain"))["transaction_id"] == plain["transaction_id"]
    assert send(client, "transactions", purchase(owner, "beli-lama"))["movement_id"] == traded["movement_id"]
    assert send(client, "movements", movement(owner, "pindah-lama"))["movement_id"] == moved["movement_id"]
    mismatch(client, "transactions", expense(owner, "lama-contoh", amount=1))
    mismatch(client, "transactions", expense(owner, "lama-contoh", type="income"))
    mismatch(client, "transactions", purchase(owner, "beli-lama", units=1))
    mismatch(client, "movements", movement(owner, "pindah-lama", amount=1))


@pytest.mark.parametrize("path,body", [
    ("transactions", expense), ("transactions", purchase), ("movements", movement),
])
def test_the_same_request_sent_twice_at_once_records_one(client, owner, path, body):
    from app.main import app

    request = body(owner, f"bersamaan-{uuid4().hex}")
    clients = [TestClient(app, base_url="https://testserver", headers=dict(client.headers)) for _ in range(4)]
    with ThreadPoolExecutor(max_workers=4) as executor:
        answers = list(executor.map(lambda c: send(c, path, request), clients))
    identity = "movement_id" if path == "movements" else "transaction_id"
    assert len({answer[identity] for answer in answers}) == 1
    assert sum(1 for answer in answers if answer.get("idempotent")) == 3


def test_keys_belong_to_one_owner(client, owner):
    execute("INSERT INTO accounts (user_id, name, type, initial_balance) VALUES (%s, 'Kas Lain', 'bank', 1000000)", owner["stranger_id"])
    other_cash = str(fetch("SELECT id FROM accounts WHERE user_id = %s", owner["stranger_id"])[0]["id"])
    first = send(client, "transactions", expense(owner, "kunci-contoh"))
    owner["sign_in"](owner["stranger_id"])
    second = send(client, "transactions", expense(owner, "kunci-contoh", account_id=other_cash, amount=1_000))
    assert second["transaction_id"] != first["transaction_id"]
