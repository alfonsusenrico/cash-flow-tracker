"""What an account is worth and whether that figure is a valuation (fix-money-integrity D5).

A price is per unit as soon as a holding has units or a market symbol, so it is multiplied or not used at
all. Only a holding with neither carries its total value in `last_price`.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

BalanceSource = Literal["ledger", "valuation"]


@dataclass(frozen=True)
class HoldingValue:
    balance: int
    source: BalanceSource
    cost_basis: int | None = None
    gain: int | None = None
    gain_percent: float | None = None


def is_holding(account: Mapping[str, Any]) -> bool:
    return account.get("type") == "investment" or account.get("instrument_type") is not None


def needs_units_for_value(account: Mapping[str, Any]) -> bool:
    """The holding is priced per unit but has no units, so a total value cannot be stored for it."""
    if not is_holding(account):
        return False
    units = account.get("units")
    return bool(account.get("instrument_symbol")) if units is None else units == 0


def _positive(value: Any) -> float | None:
    return float(value) if value is not None and value > 0 else None


def _with_gain(balance: int, source: BalanceSource, cost: int | None) -> HoldingValue:
    if cost is None:
        return HoldingValue(balance, source)
    gain = balance - cost
    return HoldingValue(balance, source, cost, gain, round(gain / cost * 100, 2) if cost > 0 else None)


def _amount_tracked(account: Mapping[str, Any], ledger_balance: int) -> HoldingValue:
    price, cost = account.get("last_price"), account.get("investment_cost_basis")
    balance = int(price) if price is not None else ledger_balance
    return _with_gain(balance, "valuation", int(cost) if cost is not None else None)


def _recorded_cost(account: Mapping[str, Any], units: float | None) -> int | None:
    average = _positive(account.get("avg_buy_price"))
    if units and average:
        return int(round(units * average))
    if (account.get("initial_balance") or 0) > 0:
        return int(account["initial_balance"])
    # Without units the average price field holds the total paid.
    return int(round(average)) if average else None


def is_valued(account: Mapping[str, Any]) -> bool:
    """The shown balance is a market or manual valuation, not the sum of the account's transactions."""
    return value_account(account, ledger_balance=0).source == "valuation"


def value_account(account: Mapping[str, Any], ledger_balance: int) -> HoldingValue:
    if account.get("investment_tracking_mode") == "amount":
        return _amount_tracked(account, ledger_balance)
    if needs_units_for_value(account):
        sold_out = account.get("units") == 0
        return HoldingValue(0, "valuation", cost_basis=0, gain=0) if sold_out else HoldingValue(ledger_balance, "ledger")
    units, price = _positive(account.get("units")), _positive(account.get("last_price"))
    cost = _recorded_cost(account, units)
    if units and price:
        return _with_gain(int(round(units * price)), "valuation", cost)
    if not is_holding(account):
        return HoldingValue(ledger_balance, "ledger", cost_basis=cost)
    balance, source = (int(price), "valuation") if price and not units else (ledger_balance, "ledger")
    if balance == cost:
        return HoldingValue(balance, source, cost_basis=cost)
    return _with_gain(balance, source, cost)
