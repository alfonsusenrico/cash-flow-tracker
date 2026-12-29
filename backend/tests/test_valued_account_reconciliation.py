"""Only ledger balances are adjusted to an actual balance (fix-money-integrity D6). Synthetic data only."""
import pytest

from test_investment_trade_reversal import cash_balance, execute, fetch, owner, trade  # noqa: F401 - fixture


@pytest.fixture
def priced_stock(client, owner):
    trade(client, owner, "buy", 100, 10_000)
    execute("UPDATE accounts SET last_price = 12000 WHERE id = %s", owner["stock"])
    return owner["stock"]


def adjustments(owner):
    return fetch("SELECT COUNT(*) AS n FROM transactions WHERE user_id = %s AND source = 'reconcile'", owner["user_id"])[0]["n"]


def reconcile(client, account_id, balance):
    return client.post(f"/api/accounts/{account_id}/reconcile", json={"actual_balance": balance})


def batch(client, *items):
    return client.post("/api/accounts/batch-reconcile", json={
        "items": [{"account_id": account_id, "actual_balance": balance} for account_id, balance in items],
    })


def test_a_priced_stock_is_refused_alone(client, owner, priced_stock):
    response = reconcile(client, priced_stock, 1_200_000)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "valued_account_not_reconcilable"
    assert adjustments(owner) == 0


def test_a_priced_stock_stops_the_whole_batch(client, owner, priced_stock):
    response = batch(client, (owner["cash"], 5_000_000), (priced_stock, 1_200_000))
    assert response.status_code == 409, response.text
    detail = response.json()["detail"]
    assert (detail["code"], detail["account_id"]) == ("valued_account_not_reconcilable", priced_stock)
    assert (adjustments(owner), cash_balance(owner)) == (0, 9_000_000)


@pytest.mark.parametrize("columns", [
    "units = 0, last_price = 3340",
    "instrument_type = 'deposit', instrument_symbol = NULL, units = NULL, last_price = 10450000",
])
def test_sold_out_and_manually_valued_holdings_are_refused(client, owner, columns):
    execute(f"UPDATE accounts SET {columns} WHERE id = %s", owner["stock"])
    assert reconcile(client, owner["stock"], 100_000).json()["detail"]["code"] == "valued_account_not_reconcilable"
    assert adjustments(owner) == 0


def test_an_amount_product_keeps_its_own_message(client, owner):
    execute(
        """UPDATE accounts SET instrument_type = 'mutual_fund', instrument_symbol = NULL, units = NULL,
               investment_tracking_mode = 'amount', last_price = 100000 WHERE id = %s""", owner["stock"],
    )
    assert reconcile(client, owner["stock"], 100_000).json()["detail"]["code"] == "amount_valuation_required"


def test_a_broker_cash_account_stays_eligible(client, owner):
    broker_cash = str(fetch_id(owner, "Kas Broker Contoh"))
    assert reconcile(client, broker_cash, 300_000).status_code == 200
    assert batch(client, (broker_cash, 250_000)).status_code == 200
    accounts = client.get("/api/accounts").json()["accounts"]
    assert next(a for a in accounts if a["id"] == broker_cash)["balance"] == 250_000


def fetch_id(owner, name):
    execute("INSERT INTO accounts (user_id, name, type, initial_balance) VALUES (%s, %s, 'investment', 0)", owner["user_id"], name)
    return fetch("SELECT id FROM accounts WHERE user_id = %s AND name = %s", owner["user_id"], name)[0]["id"]


def test_a_parent_is_refused_while_a_pocket_is_active(client, owner):
    execute(
        "INSERT INTO accounts (user_id, name, type, initial_balance, parent_id) VALUES (%s, 'Kantong Contoh', 'bank', 50000, %s)",
        owner["user_id"], owner["savings"],
    )
    response = reconcile(client, owner["savings"], 1)
    assert (response.status_code, response.json()["detail"]["code"]) == (409, "account_has_pockets")
    assert adjustments(owner) == 0
    execute("UPDATE accounts SET is_archived = TRUE WHERE parent_id = %s", owner["savings"])
    assert reconcile(client, owner["savings"], 9_000_000).status_code == 200
    assert cash_balance(owner, "savings") == 9_000_000


def test_another_owner_cannot_reconcile(client, owner):
    owner["sign_in"](owner["stranger_id"])
    assert reconcile(client, owner["cash"], 1).status_code == 404
