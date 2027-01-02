import json
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field, model_validator

from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.i18n import current_region, format_money, language_for_user, notice, t
from app.services.ledger_mutations import (
    LIQUID_ACCOUNT_TYPES,
    create_bilateral_movement,
    delete_movement_rows,
    ensure_generic_movement_accounts,
    lock_owned_accounts,
    movement_kakeibo,
)
from app.services.auth import get_current_user
from app.services.credit_accounts import book_credit_fee, is_credit
from app.services.entity_names import resolve_account_name
from app.services.investment_topups import reject_topup_movement
from app.services.investment_trades import is_trade_movement
from app.services.merchant_memory import record_owner_corrections, snapshot_rows
from app.services.movement_pairing import complete_movement, undo_movement_fee
from app.services.notification_application import account_label, committed_snapshot
from app.services.provenance import OWNER_EDIT_ASSIGNMENTS, system_provenance
from app.services.review_undo import ActionRecorder
from app.services.set_aside import match_purchases
from app.services.submission_identity import ensure_same_request, leg_keys, lock_submission, request_fingerprint

router = APIRouter(prefix="/movements", tags=["Movements"])


class MovementCreate(BaseModel):
    source_account_id: UUID | None = None
    target_account_id: UUID | None = None
    source_account_name: str | None = Field(default=None, max_length=100)
    target_account_name: str | None = Field(default=None, max_length=100)
    amount: int = Field(gt=0)
    notes: str | None = Field(default=None, max_length=500)
    date: datetime | None = None
    idempotency_key: str | None = Field(default=None, max_length=64)
    # Interest or a fee charged with a credit bill; booked as its own expense on the credit account (D6).
    fee: int | None = Field(default=None, gt=0)


class MovementUpdate(BaseModel):
    source_account_id: UUID
    target_account_id: UUID
    amount: int = Field(gt=0)
    notes: str | None = Field(default=None, max_length=500)
    date: datetime | None = None


class MovementMerge(BaseModel):
    expense_transaction_id: UUID
    income_transaction_id: UUID


class MovementCompletion(BaseModel):
    transaction_id: UUID
    target_account_id: UUID | None = None
    source_account_id: UUID | None = None
    # Confirms a new leg although the chosen account already has a matching transaction.
    create_new: bool = False

    @model_validator(mode="after")
    def one_counterpart_account(self) -> "MovementCompletion":
        if (self.target_account_id is None) == (self.source_account_id is None):
            raise ValueError("Give exactly one of target_account_id and source_account_id")
        return self


from app.services.movement_linkage import (
    ensure_internal_movement_categories as _ensure_internal_movement_categories,
    link_transactions_as_movement,
    movement_name,
)


def _typed_name(payload: MovementCreate | MovementUpdate) -> str | None:
    """The name the owner typed, or None. A movement's `notes` field is stored as its legs' name."""
    return (payload.notes or "").strip() or None


def recorded_movement(cur, user_id: str, payload: MovementCreate, fingerprint: str) -> dict[str, Any] | None:
    """The movement an earlier request with this key recorded, or None when the key is new."""
    out_key, in_key = leg_keys(payload.idempotency_key)
    cur.execute(
        "SELECT id, movement_id, amount, request_fingerprint FROM transactions WHERE user_id = %s AND idempotency_key = %s",
        (user_id, out_key),
    )
    outbound = cur.fetchone()
    if not outbound:
        return None
    ensure_same_request(outbound, fingerprint, matches_without_fingerprint=outbound["amount"] == payload.amount)
    cur.execute("SELECT id FROM transactions WHERE user_id = %s AND idempotency_key = %s", (user_id, in_key))
    inbound = cur.fetchone()
    return {
        "ok": True,
        "movement_id": str(outbound["movement_id"]) if outbound["movement_id"] else None,
        "expense_transaction_id": str(outbound["id"]),
        "income_transaction_id": str(inbound["id"]) if inbound else None,
        "idempotent": True,
        "message": notice("movement_duplicate"),
    }


@router.post("")
def create_movement(payload: MovementCreate, current_user: dict = Depends(get_current_user)):
    user_id = current_user["id"]
    from app.routers.transactions import resolve_effective_account

    if payload.source_account_id and payload.target_account_id and payload.source_account_id == payload.target_account_id:
        raise api_error(400, ErrorCode.SAME_ACCOUNT)

    tx_date = payload.date or datetime.now(timezone.utc)

    fingerprint = request_fingerprint(payload) if payload.idempotency_key else None

    with db_conn() as conn:
        with conn.cursor() as cur:
            if fingerprint:
                lock_submission(cur, user_id, payload.idempotency_key)
                if recorded := recorded_movement(cur, user_id, payload, fingerprint):
                    return recorded

            # Fetch all user accounts
            cur.execute(
                "SELECT id, parent_id, name, type, instrument_type, instrument_symbol, default_funding_account_id, default_pocket_id FROM accounts WHERE user_id = %s AND is_archived = FALSE",
                (user_id,),
            )
            accounts = cur.fetchall()
            found_accounts = {str(r["id"]): r for r in accounts}

            # 1. Resolve source account
            source_id = None
            matched_source = None
            if payload.source_account_id:
                sid = str(payload.source_account_id)
                matched_source = found_accounts.get(sid)
                if not matched_source:
                    raise api_error(404, ErrorCode.SOURCE_ACCOUNT_NOT_FOUND)
            elif payload.source_account_name:
                matched_source = resolve_account_name(payload.source_account_name, accounts, field="source_account_name")
            else:
                raise api_error(422, ErrorCode.SOURCE_ACCOUNT_REQUIRED)

            effective_source = resolve_effective_account(cur, user_id, matched_source, accounts)
            if not effective_source:
                raise api_error(404, ErrorCode.SOURCE_POCKET_NOT_FOUND)
            source_id = str(effective_source["id"])

            # 2. Resolve target account
            target_id = None
            matched_target = None
            if payload.target_account_id:
                tid = str(payload.target_account_id)
                matched_target = found_accounts.get(tid)
                if not matched_target:
                    raise api_error(404, ErrorCode.TARGET_ACCOUNT_NOT_FOUND)
            elif payload.target_account_name:
                matched_target = resolve_account_name(payload.target_account_name, accounts, field="target_account_name")
            else:
                raise api_error(422, ErrorCode.TARGET_ACCOUNT_REQUIRED)

            effective_target = resolve_effective_account(cur, user_id, matched_target, accounts)
            if not effective_target:
                raise api_error(404, ErrorCode.TARGET_POCKET_NOT_FOUND)
            target_id = str(effective_target["id"])

            if source_id == target_id:
                raise api_error(400, ErrorCode.SAME_ACCOUNT)

            # 3. Get/seed internal movement categories
            expense_cat_id, income_cat_id = _ensure_internal_movement_categories(cur, user_id)

            locked = lock_owned_accounts(cur, user_id, [source_id, target_id])
            ensure_generic_movement_accounts(locked[source_id], locked[target_id])
            if payload.fee is not None and (not is_credit(locked[target_id]) or payload.fee > payload.amount):
                raise api_error(422, ErrorCode.CREDIT_FEE_NOT_ALLOWED)
            result = create_bilateral_movement(
                cur,
                user_id=user_id,
                source_id=source_id,
                target_id=target_id,
                amount=payload.amount,
                name=_typed_name(payload) or movement_name(cur, user_id, target_id),
                tx_date=tx_date,
                expense_category_id=expense_cat_id,
                income_category_id=income_cat_id,
                source_account=locked[source_id],
                target_account=locked[target_id],
                idempotency_key=payload.idempotency_key,
                request_fingerprint=fingerprint,
                provenance=system_provenance("movement"),
            )
            if payload.fee is not None:
                result["fee_transaction_id"] = book_credit_fee(
                    cur, user_id, target_id, result["movement_id"], payload.fee, tx_date,
                )

            conn.commit()

    return {
        "ok": True,
        **result,
        "message": notice("movement_recorded", amount=format_money(payload.amount, current_region(), "figure"),
                          source=effective_source["name"], target=effective_target["name"]),
    }


@router.post("/merge")
def merge_transactions_as_movement(
    payload: MovementMerge,
    current_user: dict = Depends(get_current_user),
):
    user_id = current_user["id"]
    with db_conn() as conn:
        with conn.cursor() as cur:
            expense_id, income_id = str(payload.expense_transaction_id), str(payload.income_transaction_id)
            # Serialises with notification processing, so the undo record's before images stay exact.
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"notification:{user_id}",))
            recorder = ActionRecorder(cur, user_id, "movement_merge")
            recorder.capture([expense_id, income_id])
            cur.execute("SELECT movement_id FROM transactions WHERE user_id = %s AND id = ANY(%s)", (current_user["id"], [expense_id, income_id]))
            for row in cur.fetchall():
                reject_topup_movement(cur, current_user["id"], str(row["movement_id"]) if row["movement_id"] else None)
            cur.execute(
                """SELECT 1 FROM notification_events WHERE user_id = %s AND transaction_id = ANY(%s) LIMIT 1""",
                (current_user["id"], [expense_id, income_id]),
            )
            from_notification = cur.fetchone() is not None
            leg_name = None
            if from_notification:
                cur.execute("SELECT account_id FROM transactions WHERE user_id = %s AND id = %s", (current_user["id"], income_id))
                target = cur.fetchone()
                leg_name = movement_name(cur, current_user["id"], str(target["account_id"])) if target else None
            # Names written by notification processing describe one leg; a name the owner wrote is kept.
            result = link_transactions_as_movement(
                cur, current_user["id"], expense_id, income_id, name=leg_name, owner_edit=True,
            )
            undo = recorder.finish()
        conn.commit()
    return {**result, **undo}


@router.post("/complete")
def complete_one_sided_movement(payload: MovementCompletion, current_user: dict = Depends(get_current_user)):
    """Create the missing leg of a one-sided own transfer and link both legs as one movement."""
    role = "target" if payload.target_account_id else "source"
    account_id = str(payload.target_account_id or payload.source_account_id)
    with db_conn() as conn:
        with conn.cursor() as cur:
            recorder = ActionRecorder(cur, current_user["id"], "movement_complete")
            result = complete_movement(
                cur, current_user["id"], str(payload.transaction_id), counterpart_account_id=account_id, role=role,
                create_new=payload.create_new, recorder=recorder,
            )
            undo = recorder.finish(created_transaction_ids=[] if result.get("idempotent") else [
                result.get("created_transaction_id")])
        conn.commit()
    return {**result, **undo}


@router.post("/{movement_id}/split")
def split_movement(movement_id: UUID, current_user: dict = Depends(get_current_user)):
    """Undo a movement link, keeping both legs' accounts, dates, and names.

    A transfer fee split off at pairing returns to the outbound leg, so each leg again shows the amount
    its account actually moved.
    """
    user_id = current_user["id"]
    with db_conn() as conn:
        with conn.cursor() as cur:
            reject_topup_movement(cur, user_id, str(movement_id))
            cur.execute(
                """SELECT id, type, account_id, amount, name FROM transactions
                   WHERE user_id = %s AND movement_id = %s ORDER BY id FOR UPDATE""",
                (user_id, str(movement_id)),
            )
            legs = cur.fetchall()
            if len(legs) != 2:
                raise api_error(404, ErrorCode.MOVEMENT_NOT_FOUND)
            outbound = next(leg for leg in legs if leg["type"] == "expense")
            outbound["amount"] = int(outbound["amount"]) + undo_movement_fee(cur, user_id, str(movement_id), str(outbound["id"]))
            # Rows the owner split apart are never paired automatically again.
            cur.execute(
                "UPDATE transactions SET owner_split_at = NOW() WHERE user_id = %s AND movement_id = %s",
                (user_id, str(movement_id)),
            )
            cur.execute(
                """SELECT a.id, a.name, a.type, a.parent_id, a.instrument_type
                   FROM accounts a WHERE a.user_id = %s
                     AND (a.id = ANY(%s) OR a.id IN (SELECT parent_id FROM accounts
                                                     WHERE user_id = %s AND id = ANY(%s)))""",
                (user_id, [leg["account_id"] for leg in legs], user_id, [leg["account_id"] for leg in legs]),
            )
            accounts = cur.fetchall()
            by_id = {str(row["id"]): row for row in accounts}
            ensure_generic_movement_accounts(by_id[str(legs[0]["account_id"])], by_id[str(legs[1]["account_id"])])
            cur.execute(
                """SELECT id, transaction_id, interpretation FROM notification_events
                   WHERE user_id = %s AND movement_id = %s ORDER BY id FOR UPDATE""",
                (user_id, str(movement_id)),
            )
            events = cur.fetchall()
            recorded_by = {str(event["transaction_id"]): event for event in events if event["transaction_id"]}
            for leg in legs:
                category_id, kakeibo = None, None
                evidence = (recorded_by.get(str(leg["id"])) or {}).get("interpretation") or {}
                if evidence.get("category_id"):
                    cur.execute(
                        """SELECT id FROM categories WHERE user_id = %s AND id = %s AND kind = %s
                           AND is_archived = FALSE""",
                        (user_id, evidence["category_id"], leg["type"]),
                    )
                    if cur.fetchone():
                        category_id = evidence["category_id"]
                        kakeibo = evidence.get("kakeibo") if leg["type"] == "expense" else None
                if category_id:
                    cur.execute(
                        """UPDATE transactions SET movement_id = NULL, movement_role = NULL,
                           category_id = %s, kakeibo_type = %s WHERE user_id = %s AND id = %s""",
                        (category_id, kakeibo, user_id, leg["id"]),
                    )
                else:
                    cur.execute(
                        "UPDATE transactions SET movement_id = NULL, movement_role = NULL WHERE user_id = %s AND id = %s",
                        (user_id, leg["id"]),
                    )
            legs_by_id = {str(leg["id"]): leg for leg in legs}
            for event in events:
                leg = legs_by_id.get(str(event["transaction_id"]))
                if not leg:
                    cur.execute(
                        "UPDATE notification_events SET movement_id = NULL, confirmed_role = NULL WHERE id = %s",
                        (event["id"],),
                    )
                    continue
                label = account_label(by_id[str(leg["account_id"])], accounts)
                key = f"notification:{event['id']}"
                snapshot = committed_snapshot(
                    key=key, kind=leg["type"], description=leg["name"] or t(language_for_user(current_user), "notes.transaction"),
                    amount=int(leg["amount"]),
                    source=label if leg["type"] == "expense" else None,
                    target=label if leg["type"] == "income" else None,
                )
                cur.execute(
                    """UPDATE notification_events SET movement_id = NULL, confirmed_role = NULL,
                       result_key = %s, result_snapshot = %s, updated_at = NOW() WHERE id = %s""",
                    (key, json.dumps(snapshot), event["id"]),
                )
        conn.commit()
    return {"ok": True, "movement_id": str(movement_id), "transaction_ids": [str(leg["id"]) for leg in legs]}


@router.patch("/{movement_id}")
def update_movement(
    movement_id: UUID,
    payload: MovementUpdate,
    current_user: dict = Depends(get_current_user),
):
    user_id = current_user["id"]
    source_id = str(payload.source_account_id)
    target_id = str(payload.target_account_id)
    if source_id == target_id:
        raise api_error(400, ErrorCode.SAME_ACCOUNT)

    with db_conn() as conn:
        with conn.cursor() as cur:
            reject_topup_movement(cur, user_id, str(movement_id))
            if is_trade_movement(cur, user_id, str(movement_id)):
                raise api_error(422, ErrorCode.INVESTMENT_TRADE_REQUIRED)
            cur.execute(
                "SELECT id, movement_role, name, account_id, amount FROM transactions WHERE user_id = %s AND movement_id = %s FOR UPDATE",
                (user_id, str(movement_id)),
            )
            movement_rows = cur.fetchall()
            if {row["movement_role"] for row in movement_rows} != {"outbound", "inbound"}:
                raise api_error(404, ErrorCode.MOVEMENT_NOT_FOUND)
            locked = lock_owned_accounts(cur, user_id, [source_id, target_id])
            ensure_generic_movement_accounts(locked[source_id], locked[target_id])
            from app.services.ledger_mutations import ensure_sufficient_funds

            outbound = next(row for row in movement_rows if row["movement_role"] == "outbound")
            already_taken = int(outbound["amount"]) if str(outbound["account_id"]) == source_id else 0
            # The source may sit below zero after a settled notification; only extra money is checked.
            if payload.amount > already_taken:
                ensure_sufficient_funds(
                    cur,
                    user_id,
                    locked[source_id],
                    payload.amount,
                    exclude_movement_id=str(movement_id),
                )
            tx_date = payload.date or datetime.now(timezone.utc)
            inbound = next(row for row in movement_rows if row["movement_role"] == "inbound")
            previous_generated = movement_name(cur, user_id, str(inbound["account_id"]))
            chosen_name = _typed_name(payload) or previous_generated
            # The form sends the current name back, so a generated one follows the money to its new destination.
            leg_name = movement_name(cur, user_id, target_id) if chosen_name == previous_generated else chosen_name
            from app.services.ledger_mutations import movement_kakeibo

            kakeibo = movement_kakeibo(locked[source_id], locked[target_id])
            renamed = any(row["name"] != chosen_name for row in movement_rows)
            before_classification = (
                snapshot_rows(cur, user_id, [str(row["id"]) for row in movement_rows]) if renamed else {}
            )
            cur.execute(
                """
                UPDATE transactions
                SET account_id = CASE movement_role WHEN 'outbound' THEN %s::uuid ELSE %s::uuid END,
                    amount = %s, name = %s, date = %s,
                    kakeibo_type = CASE movement_role WHEN 'outbound' THEN %s ELSE NULL END,
                    updated_at = NOW()
                WHERE user_id = %s AND movement_id = %s
                """,
                (source_id, target_id, payload.amount, leg_name, tx_date, kakeibo, user_id, str(movement_id)),
            )
            if renamed:
                cur.execute(
                    f"""UPDATE transactions SET review_status = 'reviewed', {OWNER_EDIT_ASSIGNMENTS}
                        WHERE user_id = %s AND movement_id = %s""",
                    (user_id, str(movement_id)),
                )
                record_owner_corrections(cur, user_id, before_classification)
            match_purchases(cur, user_id, [inbound["account_id"], target_id])
            conn.commit()
    return {"ok": True, "movement_id": str(movement_id)}


@router.delete("/{movement_id}")
def delete_movement(movement_id: UUID, current_user: dict = Depends(get_current_user)):
    user_id = current_user["id"]
    with db_conn() as conn:
        with conn.cursor() as cur:
            reject_topup_movement(cur, user_id, str(movement_id))
            delete_movement_rows(cur, user_id, str(movement_id))
            conn.commit()
    return {"ok": True, "movement_id": str(movement_id)}
