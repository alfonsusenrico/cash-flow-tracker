from __future__ import annotations

from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from hashlib import sha256
import json
from typing import Any
from uuid import uuid4

from psycopg.types.json import Jsonb

from app.errors import ErrorCode, api_error
from app.i18n import account_language, t
from app.services.holding_valuation import value_account
from app.services.ledger_mutations import (
    LIQUID_ACCOUNT_TYPES,
    create_bilateral_movement,
    ensure_sufficient_funds,
    get_locked_ledger_balance,
    lock_owned_accounts,
    movement_kakeibo,
)
from app.services.merchant_memory import record_owner_corrections, snapshot_rows
from app.services.movement_linkage import ensure_internal_movement_categories
from app.services.provenance import OWNER_EDIT_ASSIGNMENTS, system_provenance
from app.services.reimbursement_links import drop_invalid_links
from app.services.topup_learning import record_answer

def topup_name(cur, user_id: str) -> str:
    """ "Top up Investasi", written in the owner's language at creation (D6)."""
    return t(account_language(cur, user_id)[0], "notes.topup")
# A debit recorded as a top-up from the owner's repeated conversions (clarify-review-and-learn-topups D8).
LEARNED_ASSIGNMENTS = "classified_by = 'habit', classification_confidence = NULL"


def validate_topup_accounts(source: dict[str, Any], target: dict[str, Any]) -> None:
    if source["type"] not in LIQUID_ACCOUNT_TYPES or source.get("instrument_type"):
        raise api_error(422, ErrorCode.LIQUID_FUNDING_REQUIRED)
    if (
        target.get("instrument_type") != "mutual_fund"
        or target.get("units") is not None
        or target.get("has_children")
    ):
        raise api_error(422, ErrorCode.AMOUNT_PRODUCT_REQUIRED)
    if str(source["id"]) == str(target["id"]):
        raise api_error(422, ErrorCode.DISTINCT_ACCOUNTS_REQUIRED)


def initialize_amount_tracking(cur, user_id: str, account: dict[str, Any]) -> dict[str, Any]:
    if account.get("investment_tracking_mode") == "amount":
        return account
    ledger_balance = get_locked_ledger_balance(cur, user_id, str(account["id"]))
    value = value_account(account, ledger_balance).balance
    basis = None
    if int(account.get("initial_balance") or 0) > 0:
        basis = int(account["initial_balance"])
    elif not account.get("instrument_symbol") and account.get("avg_buy_price") is not None and account["avg_buy_price"] > 0:
        basis = int(round(account["avg_buy_price"]))
    elif value == 0 and ledger_balance == 0:
        basis = 0
    cur.execute(
        """UPDATE accounts SET investment_tracking_mode = 'amount',
               investment_cost_basis = %s, last_price = %s, updated_at = NOW()
           WHERE id = %s AND user_id = %s""",
        (basis, value, account["id"], user_id),
    )
    return {**account, "investment_tracking_mode": "amount", "investment_cost_basis": basis, "last_price": value}


def apply_contribution_delta(cur, user_id: str, account: dict[str, Any], delta: int) -> None:
    value = int(account["last_price"]) + delta
    old_basis = account.get("investment_cost_basis")
    basis = int(old_basis) + delta if old_basis is not None else None
    if value < 0 or (basis is not None and basis < 0):
        raise api_error(409, ErrorCode.INVALID_INVESTMENT_REVERSAL)
    if value > 2**63 - 1 or (basis is not None and basis > 2**63 - 1):
        raise api_error(422, ErrorCode.INVESTMENT_AMOUNT_OVERFLOW)
    cur.execute(
        """UPDATE accounts SET last_price = %s, investment_cost_basis = %s,
               investment_value_estimated = TRUE, updated_at = NOW()
           WHERE id = %s AND user_id = %s""",
        (value, basis, account["id"], user_id),
    )


def whole_rupiah(value: Decimal) -> int:
    return int(value.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def convert_product_to_amount(cur, user_id: str, account_id: str) -> None:
    """Switch a unit-tracked mutual fund to amount tracking, keeping its value and invested cost."""
    account = lock_owned_accounts(cur, user_id, [account_id])[account_id]
    if account.get("investment_tracking_mode") == "amount":
        raise api_error(409, ErrorCode.ALREADY_AMOUNT_TRACKED)
    if account.get("instrument_type") != "mutual_fund" or account.get("units") is None or account.get("has_children"):
        raise api_error(422, ErrorCode.UNIT_MUTUAL_FUND_REQUIRED)
    units = Decimal(account["units"])
    if units == 0:
        value = 0
    elif account.get("last_price") is not None:
        value = whole_rupiah(units * Decimal(account["last_price"]))
    else:
        value = get_locked_ledger_balance(cur, user_id, account_id)
    avg_buy_price = Decimal(account["avg_buy_price"]) if account.get("avg_buy_price") is not None else None
    basis = None
    if units == 0:
        basis = 0
    elif units > 0 and avg_buy_price is not None and avg_buy_price > 0:
        basis = whole_rupiah(units * avg_buy_price)
    elif int(account.get("initial_balance") or 0) > 0:
        basis = int(account["initial_balance"])
    if value < 0:
        raise api_error(409, ErrorCode.NEGATIVE_INVESTMENT_VALUE)
    # last_price_at stays: the value still reflects the last real valuation, not this conversion.
    cur.execute(
        """UPDATE accounts SET investment_tracking_mode = 'amount', investment_cost_basis = %s,
               last_price = %s, units = NULL, avg_buy_price = NULL,
               investment_value_estimated = FALSE, updated_at = NOW()
           WHERE id = %s AND user_id = %s""",
        (basis, value, account_id, user_id),
    )


def reject_topup_movement(cur, user_id: str, movement_id: str | None) -> None:
    if not movement_id:
        return
    cur.execute("SELECT id FROM investment_topups WHERE user_id = %s AND id = %s", (user_id, movement_id))
    if cur.fetchone():
        raise api_error(409, ErrorCode.INVESTMENT_TOPUP_LIFECYCLE_REQUIRED, extra={"investment_topup_id": movement_id})


def get_topup(cur, user_id: str, topup_id: str, *, for_update: bool = False) -> dict[str, Any]:
    lock = " FOR UPDATE" if for_update else ""
    cur.execute(
        "SELECT * FROM investment_topups WHERE user_id = %s AND id = %s" + lock,
        (user_id, topup_id),
    )
    row = cur.fetchone()
    if not row:
        raise api_error(404, ErrorCode.INVESTMENT_TOPUP_NOT_FOUND)
    return row


def topup_response(cur, row: dict[str, Any], *, idempotent: bool = False) -> dict[str, Any]:
    cur.execute(
        "SELECT id, movement_role FROM transactions WHERE user_id = %s AND movement_id = %s",
        (row["user_id"], row["id"]),
    )
    legs = {leg["movement_role"]: str(leg["id"]) for leg in cur.fetchall()}
    return {
        "ok": True,
        "idempotent": idempotent,
        "topup": {
            "id": str(row["id"]),
            "movement_id": str(row["id"]),
            "movement_kind": "investment_topup",
            "source_account_id": str(row["source_account_id"]),
            "target_account_id": str(row["target_account_id"]),
            "amount": int(row["amount"]),
            "date": row["date"].isoformat(),
            "notes": row["notes"],
            "is_deleted": row["is_deleted"],
            "expense_transaction_id": legs.get("outbound"),
            "income_transaction_id": legs.get("inbound"),
        },
    }


def resolve_topup_source(cur, user_id: str, source_id: str) -> str:
    from app.routers.transactions import resolve_effective_account

    cur.execute(
        "SELECT * FROM accounts WHERE user_id = %s AND is_archived = FALSE ORDER BY display_order, created_at, name",
        (user_id,),
    )
    accounts = cur.fetchall()
    source = next((account for account in accounts if str(account["id"]) == source_id), None)
    if not source:
        raise api_error(404, ErrorCode.FUNDING_ACCOUNT_NOT_FOUND)
    # Resolution does not write the parent's default while financial account locks are pending.
    effective = resolve_effective_account(None, user_id, source, accounts)
    return str(effective["id"])


def create_topup(
    cur,
    *,
    user_id: str,
    source_id: str,
    target_id: str,
    amount: int,
    tx_date: datetime,
    notes: str,
    idempotency_key: str,
    recurring_rule_id: str | None = None,
    recurring_execution_id: str | None = None,
    ledger_source: str = "investment",
) -> dict[str, Any]:
    fingerprint = sha256(json.dumps({
        "source": source_id,
        "target": target_id,
        "amount": amount,
        "date": tx_date.astimezone(timezone.utc).isoformat(),
        "notes": notes,
    }, sort_keys=True).encode()).hexdigest()
    # A retry identifier is locked before account state, including when the first request is in flight.
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"investment-topup:{user_id}:{idempotency_key}",))
    cur.execute(
        "SELECT * FROM investment_topups WHERE user_id = %s AND idempotency_key = %s",
        (user_id, idempotency_key),
    )
    existing = cur.fetchone()
    if existing:
        if existing["request_fingerprint"] != fingerprint:
            raise api_error(409, ErrorCode.IDEMPOTENCY_MISMATCH)
        return topup_response(cur, existing, idempotent=True)

    effective_source_id = resolve_topup_source(cur, user_id, source_id)
    locked = lock_owned_accounts(cur, user_id, [source_id, effective_source_id, target_id])
    if resolve_topup_source(cur, user_id, source_id) != effective_source_id:
        raise api_error(409, ErrorCode.FUNDING_SELECTION_CHANGED)
    source, target = locked[effective_source_id], locked[target_id]
    validate_topup_accounts(source, target)
    ensure_sufficient_funds(cur, user_id, source, amount)
    target = initialize_amount_tracking(cur, user_id, target)
    topup_id = str(uuid4())
    cur.execute(
        """INSERT INTO investment_topups (
               id, user_id, source_account_id, target_account_id, amount, date, notes,
               idempotency_key, request_fingerprint, recurring_execution_id
           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (topup_id, user_id, effective_source_id, target_id, amount, tx_date, notes,
         idempotency_key, fingerprint, recurring_execution_id),
    )
    expense_category, income_category = ensure_internal_movement_categories(cur, user_id)
    create_bilateral_movement(
        cur, user_id=user_id, source_id=effective_source_id, target_id=target_id,
        amount=amount, name=notes or topup_name(cur, user_id), tx_date=tx_date,
        expense_category_id=expense_category, income_category_id=income_category,
        source_account=source, target_account=target,
        idempotency_key=f"investment-topup:{topup_id}", recurring_rule_id=recurring_rule_id,
        is_investment_topup=True, movement_id=topup_id, provenance=system_provenance(ledger_source),
    )
    apply_contribution_delta(cur, user_id, target, amount)
    return topup_response(cur, get_topup(cur, user_id, topup_id))


def lock_convertible_expense(cur, user_id: str, transaction_id: str) -> dict[str, Any]:
    cur.execute(
        """SELECT t.*, EXISTS (
                   SELECT 1 FROM transaction_obligation_allocations toa WHERE toa.transaction_id = t.id
               ) AS has_debt_allocations
           FROM transactions t WHERE t.user_id = %s AND t.id = %s FOR UPDATE OF t""",
        (user_id, transaction_id),
    )
    expense = cur.fetchone()
    if not expense:
        raise api_error(404, ErrorCode.TRANSACTION_NOT_FOUND)
    return expense


def convert_transaction_to_topup(
    cur, *, user_id: str, transaction_id: str, target_id: str,
    suggested_target_id: str | None = None, learned_basis: dict[str, Any] | None = None, recorder=None,
) -> dict[str, Any]:
    """Turn a recorded standalone expense into the outbound leg of an amount top-up.

    The bank debit already happened, so the funding balance is not checked or changed; the expense keeps
    its notification link and idempotency key so a notification retry cannot record the debit again.
    `suggested_target_id` is the product a suggestion offered the owner; `learned_basis` marks a
    conversion the top-up learner made itself (clarify-review-and-learn-topups D6, D8).
    """
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"investment-topup-from:{user_id}:{transaction_id}",))
    expense = lock_convertible_expense(cur, user_id, transaction_id)
    if expense["movement_id"]:
        cur.execute(
            """SELECT * FROM investment_topups WHERE user_id = %s AND id = %s
                   AND is_deleted = FALSE AND converted_from->>'transaction_id' = %s""",
            (user_id, expense["movement_id"], transaction_id),
        )
        existing = cur.fetchone()
        if existing and str(existing["target_account_id"]) == target_id:
            return topup_response(cur, existing, idempotent=True)
        raise api_error(409, ErrorCode.TRANSACTION_NOT_CONVERTIBLE, extra={"reason": 'movement'})
    linked = (
        expense["obligation_id"] or expense["goal_id"] or expense["recurring_rule_id"]
        or expense["has_debt_allocations"]
    )
    if expense["type"] != "expense" or linked:
        reason = "not_expense" if expense["type"] != "expense" else "linked"
        raise api_error(409, ErrorCode.TRANSACTION_NOT_CONVERTIBLE, extra={"reason": reason})

    source_id = str(expense["account_id"])
    locked = lock_owned_accounts(cur, user_id, [source_id, target_id])
    source, target = locked[source_id], locked[target_id]
    validate_topup_accounts(source, target)
    if recorder is not None:
        # The Tinjau undo record (redesign-review-triage D10), taken under the conversion's locks.
        recorder.capture([transaction_id])
        recorder.capture_product(target_id)
    if suggested_target_id is not None and suggested_target_id != target_id:
        cur.execute("SELECT 1 FROM accounts WHERE user_id = %s AND id = %s", (user_id, suggested_target_id))
        if not cur.fetchone():
            raise api_error(404, ErrorCode.PRODUCT_NOT_FOUND)
    target = initialize_amount_tracking(cur, user_id, target)

    cur.execute(
        "SELECT 1 FROM notification_events WHERE user_id = %s AND transaction_id = %s LIMIT 1",
        (user_id, transaction_id),
    )
    from_notification = cur.fetchone() is not None
    # A name written by notification processing describes the bank text; a name the owner wrote is kept.
    notes = "" if from_notification else (expense["name"] or "")[:500]
    amount = int(expense["amount"])
    topup_id = str(uuid4())
    fingerprint = sha256(json.dumps({"transaction": transaction_id, "target": target_id}, sort_keys=True).encode()).hexdigest()
    converted_from = {
        "transaction_id": transaction_id,
        "category_id": str(expense["category_id"]) if expense["category_id"] else None,
        "kakeibo_type": expense["kakeibo_type"],
        # The expense's name, under the key `notes` that stored conversions use and restoring reads.
        "notes": expense["name"],
    }
    if learned_basis is not None:
        # Undoing a learned conversion returns the debit to Tinjau as it was (design D8).
        converted_from.update(learned=True, review_status=expense["review_status"],
                              classified_by=expense["classified_by"],
                              classification_confidence=float(expense["classification_confidence"])
                              if expense["classification_confidence"] is not None else None)
    cur.execute(
        """INSERT INTO investment_topups (
               id, user_id, source_account_id, target_account_id, amount, date, notes,
               idempotency_key, request_fingerprint, converted_from
           ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)""",
        (topup_id, user_id, source_id, target_id, amount, expense["date"], notes,
         f"transaction:{transaction_id}:{topup_id}", fingerprint, Jsonb(converted_from)),
    )
    expense_category, income_category = ensure_internal_movement_categories(cur, user_id)
    leg_name = notes or topup_name(cur, user_id)
    before_classification = snapshot_rows(cur, user_id, [transaction_id]) if learned_basis is None else {}
    classifier = OWNER_EDIT_ASSIGNMENTS if learned_basis is None else LEARNED_ASSIGNMENTS
    cur.execute(
        f"""UPDATE transactions SET movement_id = %s, movement_role = 'outbound', category_id = %s,
               kakeibo_type = %s, name = %s, review_status = 'reviewed', {classifier},
               updated_at = NOW()
           WHERE user_id = %s AND id = %s""",
        (topup_id, expense_category, movement_kakeibo(source, target), leg_name, user_id, transaction_id),
    )
    drop_invalid_links(cur, user_id, [transaction_id])
    cur.execute(
        """INSERT INTO transactions (
               user_id, account_id, category_id, type, amount, name, date,
               idempotency_key, movement_id, movement_role,
               source, review_status, classified_by, classification_confidence
           ) VALUES (%s, %s, %s, 'income', %s, %s, %s, %s, %s, 'inbound', %s, %s, %s, %s)""",
        (user_id, target_id, income_category, amount, leg_name, expense["date"],
         f"investment-topup:{topup_id}:in", topup_id, *system_provenance("investment").columns()),
    )
    if learned_basis is None:
        record_owner_corrections(cur, user_id, before_classification)
        if suggested_target_id is not None:
            outcome = "accepted" if suggested_target_id == target_id else "corrected"
            record_answer(cur, user_id, expense, outcome=outcome, suggested_id=suggested_target_id, chosen_id=target_id)
    else:
        cur.execute(
            """UPDATE notification_events SET interpretation = interpretation || jsonb_build_object('habit', %s::jsonb)
               WHERE user_id = %s AND transaction_id = %s""",
            (Jsonb(learned_basis), user_id, transaction_id),
        )
    apply_contribution_delta(cur, user_id, target, amount)
    return topup_response(cur, get_topup(cur, user_id, topup_id))


def restore_converted_expense(cur, user_id: str, row: dict[str, Any]) -> None:
    origin = row["converted_from"]
    cur.execute(
        "DELETE FROM transactions WHERE user_id = %s AND movement_id = %s AND movement_role = 'inbound'",
        (user_id, row["id"]),
    )
    cur.execute(
        """UPDATE transactions SET movement_id = NULL, movement_role = NULL, category_id = %s,
               kakeibo_type = %s, name = %s, updated_at = NOW()
           WHERE user_id = %s AND movement_id = %s AND movement_role = 'outbound'
           RETURNING id, account_id, amount, classified_by""",
        (origin.get("category_id"), origin.get("kakeibo_type"), origin.get("notes"), user_id, row["id"]),
    )
    debit = cur.fetchone()
    if not origin.get("learned") or not debit:
        return
    # Undoing a learned top-up corrects the learner: the debit waits in Tinjau again, and the deletion is
    # the owner's rejection of that product for it unless the owner had already taken the row over.
    if debit["classified_by"] == "habit":
        cur.execute(
            """UPDATE transactions SET review_status = %s, classified_by = %s, classification_confidence = %s
               WHERE user_id = %s AND id = %s""",
            (origin.get("review_status") or "needs_review", origin.get("classified_by"),
             origin.get("classification_confidence"), user_id, debit["id"]),
        )
    record_answer(cur, user_id, debit, outcome="rejected", suggested_id=str(row["target_account_id"]), chosen_id=None)


def mutate_topup(
    cur, user_id: str, topup_id: str, *, changes: dict[str, Any] | None = None, delete: bool = False
) -> dict[str, Any]:
    row = get_topup(cur, user_id, topup_id, for_update=True)
    if row["is_deleted"]:
        if delete:
            return topup_response(cur, row, idempotent=True)
        raise api_error(409, ErrorCode.INVESTMENT_TOPUP_DELETED)
    source_id, target_id = str(row["source_account_id"]), str(row["target_account_id"])
    locked = lock_owned_accounts(cur, user_id, [source_id, target_id], include_archived=True)
    updates = changes or {}
    amount = int(updates.get("amount", row["amount"]))
    delta = -int(row["amount"]) if delete else amount - int(row["amount"])
    if delta > 0:
        if locked[source_id]["is_archived"] or locked[target_id]["is_archived"]:
            raise api_error(409, ErrorCode.ARCHIVED_TOPUP_ACCOUNT)
        validate_topup_accounts(locked[source_id], locked[target_id])
        ensure_sufficient_funds(cur, user_id, locked[source_id], delta)
    cur.execute(
        "SELECT id FROM transactions WHERE user_id = %s AND movement_id = %s ORDER BY id FOR UPDATE",
        (user_id, topup_id),
    )
    if len(cur.fetchall()) != 2:
        raise api_error(409, ErrorCode.INCOMPLETE_INVESTMENT_TOPUP)
    if delta:
        apply_contribution_delta(cur, user_id, locked[target_id], delta)
    if delete:
        if row.get("converted_from"):
            # The bank debit really happened; only the product side is undone.
            restore_converted_expense(cur, user_id, row)
        else:
            cur.execute("DELETE FROM transactions WHERE user_id = %s AND movement_id = %s", (user_id, topup_id))
        cur.execute("UPDATE investment_topups SET is_deleted = TRUE, updated_at = NOW() WHERE id = %s", (topup_id,))
    else:
        tx_date = updates.get("date", row["date"])
        notes = updates.get("notes", row["notes"]) or ""
        cur.execute("SELECT id FROM transactions WHERE user_id = %s AND movement_id = %s", (user_id, topup_id))
        before_classification = snapshot_rows(cur, user_id, [str(leg["id"]) for leg in cur.fetchall()])
        cur.execute(
            """UPDATE transactions SET amount = %s, date = %s, name = %s, updated_at = NOW(),
                   owner_edited_at = CASE WHEN name IS DISTINCT FROM %s THEN NOW() ELSE owner_edited_at END,
                   classified_by = CASE WHEN name IS DISTINCT FROM %s THEN 'owner' ELSE classified_by END,
                   classification_confidence = CASE WHEN name IS DISTINCT FROM %s
                       THEN NULL ELSE classification_confidence END,
                   review_status = CASE WHEN name IS DISTINCT FROM %s THEN 'reviewed' ELSE review_status END
               WHERE user_id = %s AND movement_id = %s""",
            (amount, tx_date, notes or topup_name(cur, user_id), *([notes or topup_name(cur, user_id)] * 4), user_id, topup_id),
        )
        record_owner_corrections(cur, user_id, before_classification)
        cur.execute(
            "UPDATE investment_topups SET amount = %s, date = %s, notes = %s, updated_at = NOW() WHERE id = %s",
            (amount, tx_date, notes, topup_id),
        )
    return topup_response(cur, get_topup(cur, user_id, topup_id))
