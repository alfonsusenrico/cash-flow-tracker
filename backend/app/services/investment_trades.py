"""Unit trades and their reversal (fix-money-integrity D1, D2).

A trade is a movement whose legs carry the money; this module owns what it does to the position. The facts
stored with it are the only source for undoing it, so units are never derived from an amount or a price.
Callers hold the position's row lock.
"""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any

from app.errors import ErrorCode, api_error

UNIT_STEP = Decimal("0.000001")
RUPIAH = Decimal(1)


def trade_units(value: float | Decimal) -> Decimal:
    """Units at the precision a position stores."""
    return Decimal(str(value)).quantize(UNIT_STEP)


def is_position(account: dict[str, Any]) -> bool:
    return account.get("type") == "investment" or bool(account.get("instrument_type"))


def _whole_rupiah(value: Decimal) -> Decimal:
    return value.quantize(RUPIAH, rounding=ROUND_HALF_EVEN)


def _set_units_and_average(cur, user_id: str, account_id: str, units: Decimal | None, average: Decimal | None) -> None:
    cur.execute(
        "UPDATE accounts SET units = %s, avg_buy_price = %s, updated_at = NOW() WHERE id = %s AND user_id = %s",
        (units, average, account_id, user_id),
    )


def _set_units(cur, user_id: str, account_id: str, units: Decimal) -> None:
    cur.execute(
        "UPDATE accounts SET units = %s, updated_at = NOW() WHERE id = %s AND user_id = %s",
        (units, account_id, user_id),
    )


def record_trade(
    cur, user_id: str, movement_id: str, position: dict[str, Any], *, action: str, units: Decimal, price: Decimal,
) -> None:
    """Apply a trade to its locked position and store the facts that reverse it."""
    account_id = str(position["id"])
    units_before, average_before = position.get("units"), position.get("avg_buy_price")
    owned = trade_units(units_before or 0)
    average_after = average_before
    if action == "sell":
        _set_units(cur, user_id, account_id, owned - units)
    else:
        owned_after = owned + units
        average_after = _whole_rupiah((owned * Decimal(str(average_before or 0)) + units * price) / owned_after)
        _set_units_and_average(cur, user_id, account_id, owned_after, average_after)
    cur.execute(
        """INSERT INTO investment_trades (movement_id, user_id, account_id, action, units, price,
               units_before, average_price_before, average_price_after)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (movement_id, user_id, account_id, action, units, price, units_before, average_before, average_after),
    )


def is_trade_movement(cur, user_id: str, movement_id: str) -> bool:
    """A movement with stored facts, or one that touches an investment position."""
    cur.execute(
        """SELECT EXISTS (SELECT 1 FROM investment_trades WHERE user_id = %s AND movement_id = %s)
               OR EXISTS (
                   SELECT 1 FROM transactions t JOIN accounts a ON a.id = t.account_id
                   WHERE t.user_id = %s AND t.movement_id = %s
                     AND (a.type = 'investment' OR a.instrument_type IS NOT NULL)
               ) AS trade""",
        (user_id, movement_id, user_id, movement_id),
    )
    return bool(cur.fetchone()["trade"])


def _units_sold_since(cur, user_id: str, trade: dict[str, Any]) -> tuple[bool, Decimal]:
    """Whether a later purchase exists, and the units sold after the trade."""
    cur.execute(
        """SELECT COALESCE(BOOL_OR(action = 'buy'), FALSE) AS bought,
                  COALESCE(SUM(units) FILTER (WHERE action = 'sell'), 0) AS sold
           FROM investment_trades WHERE user_id = %s AND account_id = %s AND recorded_order > %s""",
        (user_id, str(trade["account_id"]), trade["recorded_order"]),
    )
    row = cur.fetchone()
    return row["bought"], row["sold"]


def _without_purchase(cur, user_id: str, position: dict[str, Any], trade: dict[str, Any]) -> tuple[Decimal | None, Decimal | None]:
    owned, average = position["units"], position["avg_buy_price"]
    remaining = owned - trade["units"]
    if remaining < 0:
        raise api_error(409, ErrorCode.TRADE_NOT_REVERSIBLE)
    bought_later, sold_later = _units_sold_since(cur, user_id, trade)
    units_left_by_trade = (trade["units_before"] or Decimal(0)) + trade["units"] - sold_later
    if not bought_later and average == trade["average_price_after"] and owned == units_left_by_trade:
        never_had_units = trade["units_before"] is None and remaining == 0
        return (None if never_had_units else remaining), trade["average_price_before"]
    if remaining == 0:
        return remaining, average
    remaining_cost = owned * (average or Decimal(0)) - trade["units"] * trade["price"]
    if remaining_cost < 0:
        raise api_error(409, ErrorCode.TRADE_NOT_REVERSIBLE)
    return remaining, _whole_rupiah(remaining_cost / remaining)


def reverse_trade(cur, user_id: str, accounts: dict[str, dict[str, Any]], movement_id: str) -> None:
    """Take a trade that is being deleted off its position, or refuse with 409.

    `accounts` are the locked accounts of its two legs.
    """
    cur.execute(
        "SELECT * FROM investment_trades WHERE user_id = %s AND movement_id = %s FOR UPDATE", (user_id, movement_id),
    )
    trade = cur.fetchone()
    if trade:
        position = accounts[str(trade["account_id"])]
    else:
        position = next(account for account in accounts.values() if is_position(account))
    tracked_by_amount = position.get("investment_tracking_mode") == "amount"
    if not trade:
        if position.get("units") is None and not tracked_by_amount:
            return
        raise api_error(409, ErrorCode.TRADE_FACTS_MISSING)
    if tracked_by_amount or position.get("units") is None:
        raise api_error(409, ErrorCode.TRADE_NOT_REVERSIBLE)
    account_id = str(position["id"])
    if trade["action"] == "sell":
        _set_units(cur, user_id, account_id, position["units"] + trade["units"])
    else:
        _set_units_and_average(cur, user_id, account_id, *_without_purchase(cur, user_id, position, trade))
    cur.execute("DELETE FROM investment_trades WHERE user_id = %s AND movement_id = %s", (user_id, movement_id))
