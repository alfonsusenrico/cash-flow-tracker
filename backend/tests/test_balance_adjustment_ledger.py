"""Ledger type filtering and type counts for reconciled balance adjustments
(fix-balance-adjustment-ledger-kind), on fresh synthetic owners.

Every account name, note, and amount is synthetic.
"""
from __future__ import annotations

from test_cycle_summary import account_balance, make_owner, now_utc, owner, unlimited_rate_limits  # noqa: F401 - fixtures
from test_ledger_saving_flow import listing, saver  # noqa: F401 - fixtures


def _reconcile(saver, account_key: str, actual_balance: int, notes: str):
    account_id = saver[account_key]
    response = saver.session.post(
        f"/api/accounts/{account_id}/reconcile",
        json={"actual_balance": actual_balance, "notes": notes},
    )
    assert response.status_code == 200, response.text
    return response.json()


def test_balance_adjustments_appear_in_all_and_account_list_but_never_in_movement_tabs(saver):
    # Create an ordinary expense, a real paired movement, and both positive & negative balance adjustments.
    expense_id = saver.expense(45_000, "makan")
    income_id = saver.tx("income", 300_000, category="gaji")
    moved_id = saver.move("bank", "wallet", 150_000)["movement_id"]

    # Adjust "bank" upward (+16) and then downward (-6) relative to its live balance.
    base_balance = account_balance(saver, "bank")
    _reconcile(saver, "bank", base_balance + 16, "Bunga bulanan contoh")
    _reconcile(saver, "bank", base_balance + 10, "Koreksi saldo contoh")

    all_logical = listing(saver, "logical_movements=true&include=type_counts")
    all_rows = all_logical["transactions"]
    adjustments = [row for row in all_rows if row.get("category_system_key") == "balance_adjustment"]
    assert len(adjustments) == 2
    assert {row["type"] for row in adjustments} == {"income", "expense"}
    assert all(row["movement_id"] is None for row in adjustments)
    assert all(row["is_excluded_from_budget"] is True for row in adjustments)

    # Semua includes expense + income + 1 logical movement + 2 balance adjustments = 5 rows.
    assert all_logical["total"] == 5
    assert all_logical["type_counts"]["all"] == 5
    assert all_logical["type_counts"]["expense"] == 1
    assert all_logical["type_counts"]["income"] == 1
    assert all_logical["type_counts"]["movement"] == 1

    # type=movement returns ONLY the real movement (1 logical row), never balance adjustments.
    filtered = listing(saver, "type=movement&logical_movements=true&include=type_counts")
    assert filtered["total"] == 1
    assert [row["movement_id"] for row in filtered["transactions"]] == [moved_id]
    assert filtered["type_counts"]["movement"] == 1

    # type=transfer returns raw movement legs (not logical-collapsed), still excluding balance adjustments.
    transfers = listing(saver, "type=transfer&include=type_counts")
    assert transfers["total"] == 2
    assert all(row["movement_id"] == moved_id for row in transfers["transactions"])
    assert transfers["type_counts"]["movement"] == 2

    # Non-logical movement listing returns the two legs of the real movement only.
    raw_movements = listing(saver, "type=movement&logical_movements=false&include=type_counts")
    assert raw_movements["total"] == 2
    assert all(row["movement_id"] == moved_id for row in raw_movements["transactions"])
    assert raw_movements["type_counts"]["movement"] == 2

    # Balance adjustments remain excluded from expense and income tabs too.
    expenses = listing(saver, "type=expense&logical_movements=true")
    assert [row["id"] for row in expenses["transactions"]] == [expense_id]
    incomes = listing(saver, "type=income&logical_movements=true")
    assert [row["id"] for row in incomes["transactions"]] == [income_id]

    # Balance adjustments still appear when filtering by their own account.
    bank_id = saver["bank"]
    account_list = listing(saver, f"account_id={bank_id}")
    account_adjustments = [row for row in account_list["transactions"] if row.get("category_system_key") == "balance_adjustment"]
    assert len(account_adjustments) == 2


def test_unpaired_internal_movement_remains_classified_as_movement(saver):
    # A standalone transaction with the internal_movement category (no movement_id yet) still belongs to Pindah saldo.
    unpaired_id = saver.tx("expense", 80_000, category="movement", name="Pindah contoh")
    _reconcile(saver, "bank", 20_000, "Koreksi saldo contoh")

    movements = listing(saver, "type=movement&logical_movements=true&include=type_counts")
    assert [row["id"] for row in movements["transactions"]] == [unpaired_id]
    assert movements["type_counts"]["movement"] == 1
