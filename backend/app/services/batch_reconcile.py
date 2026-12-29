"""Atomic batch balance reconciliation across multiple accounts and pockets."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.errors import ErrorCode, api_error
from app.i18n import t
from app.services.credit_accounts import is_credit
from app.services.holding_valuation import is_valued
from app.services.ledger_mutations import (
    LIQUID_ACCOUNT_TYPES,
    get_locked_ledger_balance,
    lock_owned_accounts,
)
from app.services.provenance import system_provenance
from app.services.system_categories import BALANCE_ADJUSTMENT, ensure_system_category

BATCH_RECONCILE_LIMIT = 50
MAX_BALANCE = 10**15


class BatchReconcileItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: UUID
    actual_balance: int = Field(ge=0, le=MAX_BALANCE)
    notes: str | None = Field(default=None, max_length=500)


class BatchAccountReconcile(BaseModel):
    model_config = ConfigDict(extra="forbid")

    items: list[BatchReconcileItem] = Field(min_length=1, max_length=BATCH_RECONCILE_LIMIT)
    notes: str | None = Field(default=None, max_length=500)
    record_match: bool = True

    @model_validator(mode="after")
    def validate_unique_accounts(self) -> BatchAccountReconcile:
        seen: set[UUID] = set()
        for item in self.items:
            if item.account_id in seen:
                raise ValueError("account_id must not repeat in items")
            seen.add(item.account_id)
        return self


def _clean_note(value: str | None) -> str | None:
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def ensure_reconcilable(cur, user_id: str, accounts: dict[str, dict[str, Any]]) -> None:
    """Refuse accounts whose shown balance is not their own ledger balance; an adjustment would book the gap as cash."""
    cur.execute(
        """
        SELECT DISTINCT parent_id
        FROM accounts
        WHERE user_id = %s
          AND parent_id = ANY(%s::uuid[])
          AND is_archived = FALSE
        """,
        (user_id, list(accounts)),
    )
    parents_with_active_pockets = {str(row["parent_id"]) for row in cur.fetchall()}
    for account_id, account in accounts.items():
        extra = {"account_id": account_id}
        if account_id in parents_with_active_pockets:
            raise api_error(409, ErrorCode.ACCOUNT_HAS_POCKETS, extra=extra)
        if is_credit(account):
            raise api_error(422, ErrorCode.CREDIT_ACCOUNT_NOT_ALLOWED, extra=extra)
        if account.get("investment_tracking_mode") == "amount":
            raise api_error(409, ErrorCode.AMOUNT_VALUATION_REQUIRED, extra=extra)
        if is_valued(account):
            raise api_error(409, ErrorCode.VALUED_ACCOUNT_NOT_RECONCILABLE, extra=extra)


def batch_reconcile_accounts(
    cur,
    *,
    user_id: str,
    language: str,
    payload: BatchAccountReconcile,
) -> dict[str, Any]:
    """Reconcile all requested accounts in one locked transaction, or roll back completely."""
    requested_ids = [str(item.account_id) for item in payload.items]
    locked = lock_owned_accounts(cur, user_id, requested_ids)
    ensure_reconcilable(cur, user_id, {aid: locked[aid] for aid in requested_ids})

    shared_note = _clean_note(payload.notes)
    default_note = t(language, "notes.reconciliation")
    adjustment_categories: dict[str, str] = {}
    results: list[dict[str, Any]] = []
    adjusted_count = 0
    matched_count = 0

    for item in payload.items:
        aid = str(item.account_id)
        account = locked[aid]
        previous_balance = get_locked_ledger_balance(cur, user_id, aid)
        diff = item.actual_balance - previous_balance
        transaction_id: str | None = None

        if diff != 0:
            tx_type = "income" if diff > 0 else "expense"
            category_id = adjustment_categories.get(tx_type)
            if category_id is None:
                category_id = ensure_system_category(cur, user_id, BALANCE_ADJUSTMENT, tx_type)
                adjustment_categories[tx_type] = category_id
            tx_name = _clean_note(item.notes) or shared_note or default_note
            cur.execute(
                """
                INSERT INTO transactions (
                    user_id, account_id, category_id, type, amount, name, date,
                    source, review_status, classified_by, classification_confidence
                )
                VALUES (%s, %s, %s, %s, %s, %s, NOW(), %s, %s, %s, %s)
                RETURNING id
                """,
                (user_id, aid, category_id, tx_type, abs(diff), tx_name, *system_provenance("reconcile").columns()),
            )
            transaction_id = str(cur.fetchone()["id"])
            adjusted_count += 1

        cur.execute(
            """
            UPDATE accounts
            SET reconciliation_required = FALSE,
                reconciliation_reason = NULL,
                reconciliation_event_id = NULL,
                updated_at = NOW()
            WHERE id = %s AND user_id = %s
            """,
            (aid, user_id),
        )

        is_liquid = account.get("type") in LIQUID_ACCOUNT_TYPES and not account.get("instrument_type")
        matched = False
        if payload.record_match and is_liquid:
            cur.execute(
                """
                INSERT INTO account_balance_matches (user_id, account_id, balance)
                VALUES (%s, %s, %s)
                """,
                (user_id, aid, item.actual_balance),
            )
            matched = True
            matched_count += 1

        results.append(
            {
                "account_id": aid,
                "previous_balance": previous_balance,
                "actual_balance": item.actual_balance,
                "diff": diff,
                "transaction_id": transaction_id,
                "matched": matched,
            }
        )

    return {
        "reconciled_count": len(results),
        "adjusted_count": adjusted_count,
        "matched_count": matched_count,
        "results": results,
    }
