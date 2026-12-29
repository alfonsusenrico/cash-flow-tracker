"""One rule values every holding (fix-money-integrity D5). Synthetic data only."""
import pytest

from test_investment_trade_reversal import execute, fetch, owner, trade  # noqa: F401 - fixture


def set_position(owner, **columns):
    assignments = ", ".join(f"{column} = %s" for column in columns)
    execute(f"UPDATE accounts SET {assignments} WHERE id = %s", *columns.values(), owner["stock"])


def listed(client, owner):
    accounts = client.get("/api/accounts").json()["accounts"]
    return next(account for account in accounts if account["id"] == owner["stock"])


@pytest.mark.parametrize("columns,balance,source,cost,gain", [
    ({"units": 0, "last_price": 3_340, "avg_buy_price": 3_000}, 0, "valuation", 0, 0),
    ({"units": 0, "last_price": 3_340, "initial_balance": 500_000}, 0, "valuation", 0, 0),
    ({"units": 100, "last_price": 3_340, "avg_buy_price": 3_000}, 334_000, "valuation", 300_000, 34_000),
    ({"units": 100, "last_price": None, "avg_buy_price": 3_000, "initial_balance": 300_000}, 300_000, "ledger", 300_000, None),
    ({"units": None, "last_price": 1_500, "initial_balance": 2_000_000}, 2_000_000, "ledger", None, None),
    ({"units": None, "last_price": 1_500, "avg_buy_price": 1_400, "initial_balance": 0}, 0, "ledger", None, None),
    ({"units": None, "instrument_symbol": None, "instrument_type": "deposit", "last_price": 10_450_000,
      "initial_balance": 10_000_000}, 10_450_000, "valuation", 10_000_000, 450_000),
    ({"units": None, "instrument_symbol": None, "instrument_type": "deposit", "last_price": None,
      "initial_balance": 10_000_000}, 10_000_000, "ledger", 10_000_000, None),
    ({"units": None, "instrument_symbol": None, "instrument_type": "mutual_fund", "investment_tracking_mode": "amount",
      "last_price": 1_100_000, "investment_cost_basis": 1_000_000}, 1_100_000, "valuation", 1_000_000, 100_000),
])
def test_value_source_cost_and_gain(client, owner, columns, balance, source, cost, gain):
    set_position(owner, **columns)
    account = listed(client, owner)
    assert (account["balance"], account["balance_source"], account["cost_basis"], account["capital_gain"]) == (
        balance, source, cost, gain)


def test_cash_accounts_are_ledger_balances(client, owner):
    account = next(a for a in client.get("/api/accounts").json()["accounts"] if a["id"] == owner["cash"])
    assert (account["balance"], account["balance_source"]) == (10_000_000, "ledger")


def test_a_sold_out_position_adds_nothing_to_net_worth_or_a_goal(client, owner):
    trade(client, owner, "buy", 100, 3_000)
    trade(client, owner, "sell", 100, 3_340)
    set_position(owner, last_price=3_340)
    execute("INSERT INTO goals (user_id, name, target_amount) VALUES (%s, 'Target Contoh', 500000)", owner["user_id"])
    execute(
        "INSERT INTO goal_accounts (goal_id, account_id) SELECT id, %s FROM goals WHERE user_id = %s",
        owner["stock"], owner["user_id"],
    )
    cash = 20_000_000 + 34_000
    assert client.get("/api/dashboard/net-worth").json()["net_worth"] == cash
    assert client.get("/api/goals").json()["goals"][0]["current_amount"] == 0


@pytest.mark.parametrize("columns", [{"units": 0, "last_price": 3_340}, {"units": None, "last_price": 3_340}])
def test_a_total_value_needs_units_for_a_unit_price(client, owner, columns):
    set_position(owner, **columns)
    response = client.post(f"/api/accounts/{owner['stock']}/valuation", json={"current_balance": 5_000_000})
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["code"] == "valuation_units_required"
    assert fetch("SELECT last_price FROM accounts WHERE id = %s", owner["stock"])[0]["last_price"] == 3_340


def test_a_new_holding_answers_with_the_same_rule(client, owner):
    response = client.post("/api/accounts", json={
        "name": "Saham Baru Contoh", "type": "investment", "instrument_type": "stock", "units": 0,
        "avg_buy_price": 0, "initial_balance": 250_000,
    })
    assert response.status_code == 200, response.text
    account = response.json()["account"]
    assert (account["balance"], account["balance_source"], account["cost_basis"]) == (0, "valuation", 0)


def test_a_sold_out_fund_converts_at_zero(client, owner):
    set_position(owner, instrument_type="mutual_fund", units=0, last_price=None, initial_balance=500_000)
    response = client.post(f"/api/accounts/{owner['stock']}/amount-tracking")
    assert response.status_code == 200, response.text
    account = response.json()["account"]
    assert (account["balance"], account["cost_basis"]) == (0, 0)


def test_a_first_topup_does_not_read_a_unit_price_as_the_total(client, owner):
    set_position(owner, instrument_type="mutual_fund", units=None, last_price=1_500, initial_balance=2_000_000)
    response = client.post("/api/investment-topups", json={
        "source_account_id": owner["cash"], "target_account_id": owner["stock"], "amount": 100_000,
        "date": "2026-11-02T03:00:00Z", "idempotency_key": "topup-contoh-1",
    })
    assert response.status_code == 200, response.text
    assert listed(client, owner)["balance"] == 2_100_000
