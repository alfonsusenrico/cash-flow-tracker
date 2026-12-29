"""Deleting a trade reverses its units and average price (fix-money-integrity D1-D4). Synthetic data only."""
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from test_notification_processing_database import ingest, notification, notification_owner  # noqa: F401 - fixture

CASH = 10_000_000


@pytest.fixture
def owner(client):
    from app.db.pool import db_conn
    from app.main import app
    from app.services.auth import get_current_user

    user_id, stranger_id = str(uuid4()), str(uuid4())
    with db_conn() as conn:
        for uid in (user_id, stranger_id):
            conn.execute(
                "INSERT INTO users (id, username, name, password_hash, invite_code) VALUES (%s, %s, 'Dina Contoh', 'x', 'TEST')",
                (uid, f"trade_{uuid4().hex}"),
            )

        def account(name, kind="bank", balance=0, instrument=None, symbol=None, units=None, average=None, price=None, parent=None):
            return str(conn.execute(
                """INSERT INTO accounts (user_id, name, type, initial_balance, instrument_type, instrument_symbol,
                       units, avg_buy_price, last_price, parent_id)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
                (user_id, name, kind, balance, instrument, symbol, units, average, price, parent),
            ).fetchone()["id"])

        ids = {
            "cash": account("Kas Contoh", balance=CASH),
            "savings": account("Bank Contoh", balance=CASH),
            "stock": account("Saham Contoh", "investment", instrument="stock", symbol="XMPL"),
        }
        conn.commit()

    def sign_in(uid):
        app.dependency_overrides[get_current_user] = lambda: {
            "id": uid, "username": "trade-owner", "name": "Dina Contoh", "currency": "IDR", "payday_day": 25,
        }

    sign_in(user_id)
    yield {"user_id": user_id, "stranger_id": stranger_id, "sign_in": sign_in, **ids}
    app.dependency_overrides.clear()
    with db_conn() as conn:
        conn.execute("DELETE FROM users WHERE id = ANY(%s)", ([user_id, stranger_id],))
        conn.commit()


def fetch(query, *params):
    from app.db.pool import db_conn

    with db_conn() as conn:
        return conn.execute(query, params).fetchall()


def execute(query, *params):
    from app.db.pool import db_conn

    with db_conn() as conn:
        conn.execute(query, params)
        conn.commit()


def position(owner):
    row = fetch("SELECT units, avg_buy_price FROM accounts WHERE id = %s", owner["stock"])[0]
    return row["units"], row["avg_buy_price"]


def cash_balance(owner, account="cash"):
    return int(fetch(
        """SELECT a.initial_balance + COALESCE(SUM(CASE t.type WHEN 'income' THEN t.amount ELSE -t.amount END), 0) AS balance
           FROM accounts a LEFT JOIN transactions t ON t.account_id = a.id WHERE a.id = %s GROUP BY a.id""",
        owner[account],
    )[0]["balance"])


def trade(client, owner, action, units, price, **fields):
    source, target = ("cash", "stock") if action == "buy" else ("stock", "cash")
    response = client.post("/api/transactions", json={
        "type": "expense" if action == "buy" else "income", "account_id": owner[source],
        "target_account_id": owner[target], "amount": round(units * price), "investment_action": action,
        "units": units, "price_per_unit": price, **fields,
    })
    assert response.status_code == 200, response.text
    return response.json()["movement_id"]


def leg_count(movement_id):
    return fetch("SELECT COUNT(*) AS n FROM transactions WHERE movement_id = %s", movement_id)[0]["n"]


def delete(client, movement_id):
    return client.delete(f"/api/movements/{movement_id}")


def refused(client, movement_id, code):
    response = delete(client, movement_id)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == code


def test_deleting_the_latest_purchase_restores_units_and_average(client, owner):
    trade(client, owner, "buy", 1_000, 3_340)
    latest = trade(client, owner, "buy", 600, 3_200)
    assert position(owner) == (1_600, 3_288)
    assert delete(client, latest).status_code == 200
    assert position(owner) == (1_000, 3_340)
    assert cash_balance(owner) == CASH - 3_340_000
    assert fetch("SELECT 1 FROM investment_trades WHERE movement_id = %s", latest) == []


def test_deleting_the_first_purchase_restores_an_empty_position(client, owner):
    first = trade(client, owner, "buy", 1_000, 3_340)
    assert delete(client, first).status_code == 200
    assert position(owner) == (None, None)
    assert cash_balance(owner) == CASH


def test_deleting_an_earlier_purchase_removes_its_weighted_part(client, owner):
    first = trade(client, owner, "buy", 100, 1_000)
    trade(client, owner, "buy", 100, 2_000)
    assert delete(client, first).status_code == 200
    assert position(owner) == (100, 2_000)


def test_every_purchase_can_be_deleted_in_any_order(client, owner):
    movements = [trade(client, owner, "buy", 100, price) for price in (1_000, 2_000, 3_000)]
    for index in (1, 2, 0):
        assert delete(client, movements[index]).status_code == 200
    assert position(owner)[0] in (0, None)
    assert cash_balance(owner) == CASH


def test_deleting_a_sale_returns_its_units_and_keeps_the_average(client, owner):
    trade(client, owner, "buy", 700, 1_000)
    sale = trade(client, owner, "sell", 200, 1_500)
    assert delete(client, sale).status_code == 200
    assert position(owner) == (700, 1_000)
    assert cash_balance(owner) == CASH - 700_000


def test_a_later_sale_does_not_blur_the_restored_average(client, owner):
    trade(client, owner, "buy", 500, 1_000)
    purchase = trade(client, owner, "buy", 500, 3_000)
    trade(client, owner, "sell", 400, 2_500)
    assert delete(client, purchase).status_code == 200
    assert position(owner) == (100, 1_000)


def test_a_position_edited_by_the_owner_uses_the_weighted_rule(client, owner):
    trade(client, owner, "buy", 100, 1_000)
    purchase = trade(client, owner, "buy", 100, 3_000)
    execute("UPDATE accounts SET units = 400, avg_buy_price = 2000 WHERE id = %s", owner["stock"])
    assert delete(client, purchase).status_code == 200
    assert position(owner) == (300, 1_667)


def test_fractional_units_are_reversed_without_drift(client, owner):
    trade(client, owner, "buy", 0.1, 100_000)
    purchase = trade(client, owner, "buy", 0.2, 100_000)
    assert position(owner)[0] == Decimal("0.3")
    assert delete(client, purchase).status_code == 200
    assert position(owner)[0] == Decimal("0.1")


def test_purchased_units_already_sold_keep_the_trade(client, owner):
    purchase = trade(client, owner, "buy", 100, 1_000)
    trade(client, owner, "sell", 80, 1_000)
    before = (position(owner), cash_balance(owner))
    refused(client, purchase, "trade_not_reversible")
    assert (position(owner), cash_balance(owner), leg_count(purchase)) == (*before, 2)


def test_a_trade_without_facts_is_kept(client, owner):
    purchase = trade(client, owner, "buy", 100, 1_000)
    execute("DELETE FROM investment_trades WHERE movement_id = %s", purchase)
    refused(client, purchase, "trade_facts_missing")
    assert (position(owner)[0], leg_count(purchase)) == (100, 2)


def test_a_product_switched_to_amounts_keeps_its_trades(client, owner):
    purchase = trade(client, owner, "buy", 100, 1_000)
    execute(
        """UPDATE accounts SET instrument_type = 'mutual_fund', instrument_symbol = NULL, units = NULL,
               avg_buy_price = NULL, investment_tracking_mode = 'amount', last_price = 100000 WHERE id = %s""",
        owner["stock"],
    )
    refused(client, purchase, "trade_not_reversible")
    assert leg_count(purchase) == 2


def test_another_owner_cannot_delete_a_trade(client, owner):
    purchase = trade(client, owner, "buy", 100, 1_000)
    owner["sign_in"](owner["stranger_id"])
    assert delete(client, purchase).status_code == 404
    assert (position(owner)[0], leg_count(purchase)) == (100, 2)


def test_concurrent_deletions_reverse_once(client, owner):
    from app.main import app

    trade(client, owner, "buy", 500, 1_000)
    purchase = trade(client, owner, "buy", 100, 1_000)
    clients = [TestClient(app, base_url="https://testserver", headers=dict(client.headers)) for _ in range(2)]
    with ThreadPoolExecutor(max_workers=2) as executor:
        statuses = sorted(executor.map(lambda c: delete(c, purchase).status_code, clients))
    assert statuses == [200, 404]
    assert position(owner) == (500, 1_000)


def test_a_generic_movement_is_still_deleted(client, owner):
    response = client.post("/api/movements", json={
        "source_account_id": owner["cash"], "target_account_id": owner["savings"], "amount": 50_000,
    })
    assert response.status_code == 200, response.text
    assert delete(client, response.json()["movement_id"]).status_code == 200
    assert (cash_balance(owner), cash_balance(owner, "savings")) == (CASH, CASH)


def test_a_trade_cannot_be_edited_as_a_movement(client, owner):
    purchase = trade(client, owner, "buy", 100, 1_000)
    response = client.patch(f"/api/movements/{purchase}", json={
        "source_account_id": owner["cash"], "target_account_id": owner["savings"], "amount": 40_000,
    })
    assert response.status_code == 422, response.text
    assert response.json()["detail"]["code"] == "investment_trade_required"
    assert (position(owner)[0], cash_balance(owner), cash_balance(owner, "savings")) == (100, CASH - 100_000, CASH)


BROKER = "com.stockbit.android"


def broker_position(owner):
    return fetch(
        "SELECT id, units, avg_buy_price, last_price FROM accounts WHERE user_id = %s AND instrument_symbol = 'FIKS.JK'",
        owner["user_id"],
    )[0]


def test_a_broker_purchase_is_reversed(client, notification_owner):
    ingest(client, notification("Pembelian 4 lot FIKS match di harga Rp3.340", BROKER))
    ingest(client, notification("Pembelian 2 lot FIKS match di harga Rp4.000", BROKER))
    held = broker_position(notification_owner)
    assert (held["units"], held["avg_buy_price"]) == (600, 3_560)
    latest = fetch(
        "SELECT movement_id FROM investment_trades WHERE account_id = %s ORDER BY recorded_order DESC LIMIT 1", held["id"],
    )[0]["movement_id"]
    assert delete(client, latest).status_code == 200
    held = broker_position(notification_owner)
    assert (held["units"], held["avg_buy_price"]) == (400, 3_340)
    assert cash_balance(notification_owner, "funding") == 1_000_000 - 4 * 100 * 3_340


def test_a_broker_sale_above_the_owned_units_waits_for_review(client, notification_owner):
    ingest(client, notification("Pembelian 3 lot FIKS match di harga Rp1.000", BROKER))
    before = cash_balance(notification_owner, "funding")
    sale = ingest(client, notification("Penjualan 5 lot FIKS match di harga Rp1.200", BROKER))["results"][0]
    assert sale["status"] == "needs_review"
    event = fetch("SELECT error_code, transaction_id FROM notification_events WHERE id = %s", sale["event_id"])[0]
    assert (event["error_code"], event["transaction_id"]) == ("broker_units_exceeded", None)
    held = broker_position(notification_owner)
    assert (held["units"], held["last_price"], cash_balance(notification_owner, "funding")) == (300, 1_000, before)
    assert len(fetch("SELECT 1 FROM transactions WHERE user_id = %s", notification_owner["user_id"])) == 2


def test_a_broker_sale_of_every_unit_is_recorded(client, notification_owner):
    ingest(client, notification("Pembelian 3 lot FIKS match di harga Rp1.000", BROKER))
    sale = ingest(client, notification("Penjualan 3 lot FIKS match di harga Rp1.200", BROKER))["results"][0]
    assert sale["status"] == "recorded"
    held = broker_position(notification_owner)
    assert (held["units"], held["avg_buy_price"]) == (0, 1_000)
