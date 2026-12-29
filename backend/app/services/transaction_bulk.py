"""Atomic bulk transaction actions for Transaksi (`POST /api/transactions/bulk`)."""

from __future__ import annotations

from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.errors import ErrorCode, api_error
from app.services.kakeibo import PILLAR_PATTERN, effective_pillar
from app.services.merchant_memory import record_owner_corrections, snapshot_rows
from app.services.provenance import OWNER_EDIT_ASSIGNMENTS
from app.services.reimbursement_links import drop_invalid_links
from app.services.review_undo import ActionRecorder
from app.services.tags import TAG_LIMIT, attached_tag_ids, lock_tags, resolve_tag_set

BULK_TRANSACTION_LIMIT = 200


class BulkTransactionAction(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["set_category", "add_tags", "remove_tags", "mark_reviewed"]
    transaction_ids: list[UUID] = Field(min_length=1, max_length=BULK_TRANSACTION_LIMIT)
    category_id: UUID | None = None
    kakeibo_type: str | None = Field(default=None, pattern=PILLAR_PATTERN)
    tag_ids: list[UUID] | None = None
    new_tags: list[str] | None = None

    @model_validator(mode="after")
    def validate_action_fields(self) -> BulkTransactionAction:
        if len(set(self.transaction_ids)) != len(self.transaction_ids):
            raise ValueError("transaction_ids must not repeat")
        given = self.model_fields_set - {"action", "transaction_ids"}
        allowed = {
            "set_category": {"category_id", "kakeibo_type"},
            "add_tags": {"tag_ids", "new_tags"},
            "remove_tags": {"tag_ids"},
            "mark_reviewed": set(),
        }[self.action]
        disallowed = given - allowed
        if disallowed:
            raise ValueError(f"{self.action} does not take {', '.join(sorted(disallowed))}")
        if self.action == "set_category" and self.category_id is None:
            raise ValueError("set_category requires category_id")
        if self.action == "add_tags":
            has_ids = bool(self.tag_ids)
            has_new = bool(self.new_tags)
            if not has_ids and not has_new:
                raise ValueError("add_tags requires tag_ids or new_tags")
            if self.tag_ids and len(set(self.tag_ids)) != len(self.tag_ids):
                raise ValueError("tag_ids must not repeat")
            if self.tag_ids and len(self.tag_ids) > TAG_LIMIT:
                raise ValueError(f"tag_ids must have at most {TAG_LIMIT} items")
            if self.new_tags and len(self.new_tags) > TAG_LIMIT:
                raise ValueError(f"new_tags must have at most {TAG_LIMIT} items")
        if self.action == "remove_tags":
            if not self.tag_ids:
                raise ValueError("remove_tags requires tag_ids")
            if len(set(self.tag_ids)) != len(self.tag_ids):
                raise ValueError("tag_ids must not repeat")
            if len(self.tag_ids) > TAG_LIMIT:
                raise ValueError(f"tag_ids must have at most {TAG_LIMIT} items")
        return self


def _lock_owner_transactions(cur, user_id: str, ids: list[str]) -> dict[str, dict[str, Any]]:
    cur.execute(
        """
        SELECT t.id, t.type, t.movement_id, t.category_id, t.kakeibo_type, t.name, t.note, t.merchant,
               t.offset_category_id, t.review_status, c.kakeibo_type AS category_kakeibo_type
        FROM transactions t
        LEFT JOIN categories c ON c.id = t.category_id AND c.user_id = t.user_id
        WHERE t.user_id = %s AND t.id = ANY(%s::uuid[])
        ORDER BY t.id
        FOR UPDATE OF t
        """,
        (user_id, ids),
    )
    rows = {str(row["id"]): row for row in cur.fetchall()}
    missing = [tid for tid in ids if tid not in rows]
    if missing:
        raise api_error(404, ErrorCode.TRANSACTIONS_NOT_FOUND, extra={"transaction_ids": missing})
    return rows


def _reject_movement_legs(rows: dict[str, dict[str, Any]]) -> None:
    legs = sorted(row_id for row_id, row in rows.items() if row["movement_id"])
    if legs:
        raise api_error(409, ErrorCode.MOVEMENT_LEG_NOT_EDITABLE, extra={"transaction_ids": legs})


def _classification_changed(old_row: dict[str, Any], proposed: dict[str, Any]) -> bool:
    before = (
        str(old_row["category_id"]) if old_row.get("category_id") else None,
        effective_pillar(old_row["type"], old_row.get("kakeibo_type"), old_row.get("category_kakeibo_type")),
        old_row.get("name"),
        old_row.get("merchant"),
        old_row["type"],
        str(old_row["offset_category_id"]) if old_row.get("offset_category_id") else None,
    )
    after = (
        proposed.get("category_id"),
        proposed.get("kakeibo_type"),
        proposed.get("name"),
        proposed.get("merchant"),
        proposed.get("type"),
        proposed.get("offset_category_id"),
    )
    return before != after


def _mark_rows_reviewed(cur, user_id: str, ids: list[str]) -> None:
    if not ids:
        return
    cur.execute(
        """
        UPDATE transactions
        SET review_status = 'reviewed', updated_at = NOW()
        WHERE user_id = %s AND id = ANY(%s::uuid[]) AND review_status <> 'reviewed'
        """,
        (user_id, ids),
    )


def _apply_set_category(cur, user_id: str, rows: dict[str, dict[str, Any]], payload: BulkTransactionAction) -> int:
    _reject_movement_legs(rows)
    cur.execute(
        """
        SELECT id, kind, kakeibo_type, offsets_spending
        FROM categories
        WHERE user_id = %s AND id = %s AND is_archived = FALSE
        """,
        (user_id, str(payload.category_id)),
    )
    category = cur.fetchone()
    if not category:
        raise api_error(404, ErrorCode.CATEGORY_NOT_FOUND, message_key="category_not_found_or_archived")
    if any(row["type"] != category["kind"] for row in rows.values()):
        raise api_error(422, ErrorCode.CATEGORY_TYPE_MISMATCH, message_key="category_type_mismatch_bulk")
    if payload.kakeibo_type and category["kind"] != "expense":
        raise api_error(422, ErrorCode.PILLAR_NOT_ALLOWED)

    category_id = str(category["id"])
    keeps_offset = category["kind"] == "income" and bool(category["offsets_spending"])
    changed = [
        row_id
        for row_id, row in rows.items()
        if _classification_changed(
            row,
            {
                "category_id": category_id,
                "kakeibo_type": effective_pillar(row["type"], payload.kakeibo_type, category["kakeibo_type"]),
                "name": row["name"],
                "merchant": row["merchant"],
                "type": row["type"],
                "offset_category_id": (
                    str(row["offset_category_id"]) if row["offset_category_id"] else None
                ) if keeps_offset else None,
            },
        )
    ]
    before = snapshot_rows(cur, user_id, changed)
    if changed:
        cur.execute(
            f"""
            UPDATE transactions
            SET category_id = %s,
                kakeibo_type = %s,
                offset_category_id = CASE WHEN %s THEN offset_category_id END,
                review_status = 'reviewed',
                updated_at = NOW(),
                {OWNER_EDIT_ASSIGNMENTS}
            WHERE user_id = %s AND id = ANY(%s::uuid[])
            """,
            (category_id, payload.kakeibo_type if category["kind"] == "expense" else None, keeps_offset, user_id, changed),
        )
        drop_invalid_links(cur, user_id, changed)
    _mark_rows_reviewed(cur, user_id, [row_id for row_id in rows if row_id not in before])
    return record_owner_corrections(cur, user_id, before)


def _apply_add_tags(cur, user_id: str, rows: dict[str, dict[str, Any]], payload: BulkTransactionAction) -> None:
    _reject_movement_legs(rows)
    tag_ids = [str(tid) for tid in (payload.tag_ids or [])]
    resolved_ids = resolve_tag_set(cur, user_id, tag_ids, payload.new_tags or [])
    if not resolved_ids:
        return
    to_add = set(resolved_ids)

    # Validate tag limits across every selected row before inserting anything so failures roll back cleanly.
    for tid in rows:
        existing = attached_tag_ids(cur, tid)
        if len(existing | to_add) > TAG_LIMIT:
            raise api_error(
                422,
                ErrorCode.TAG_LIMIT,
                {"limit": TAG_LIMIT},
                extra={"transaction_id": tid},
            )

    tx_ids = list(rows.keys())
    cur.execute(
        """
        INSERT INTO transaction_tags (transaction_id, tag_id, user_id)
        SELECT tx_id, tag_id, %s
        FROM unnest(%s::uuid[]) AS tx_id
        CROSS JOIN unnest(%s::uuid[]) AS tag_id
        ON CONFLICT (transaction_id, tag_id) DO NOTHING
        """,
        (user_id, tx_ids, resolved_ids),
    )


def _apply_remove_tags(cur, user_id: str, rows: dict[str, dict[str, Any]], payload: BulkTransactionAction) -> None:
    _reject_movement_legs(rows)
    tag_ids = [str(tid) for tid in (payload.tag_ids or [])]
    lock_tags(cur, user_id, tag_ids)
    cur.execute(
        """
        DELETE FROM transaction_tags
        WHERE user_id = %s
          AND transaction_id = ANY(%s::uuid[])
          AND tag_id = ANY(%s::uuid[])
        """,
        (user_id, list(rows.keys()), tag_ids),
    )


def execute_bulk_transactions(
    cur,
    *,
    user_id: str,
    payload: BulkTransactionAction,
) -> dict[str, Any]:
    """Execute one bulk action atomically inside the caller's database transaction."""
    ids = [str(value) for value in payload.transaction_ids]
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"notification:{user_id}",))
    rows = _lock_owner_transactions(cur, user_id, ids)

    corrections = 0
    undo: dict[str, Any] = {}
    if payload.action == "set_category":
        recorder = ActionRecorder(cur, user_id, "review_recategorise")
        recorder.capture(ids, learns=True)
        corrections = _apply_set_category(cur, user_id, rows, payload)
        undo = recorder.finish()
    elif payload.action == "mark_reviewed":
        recorder = ActionRecorder(cur, user_id, "review_accept")
        recorder.capture(ids, learns=False)
        _mark_rows_reviewed(cur, user_id, ids)
        undo = recorder.finish()
    elif payload.action == "add_tags":
        _apply_add_tags(cur, user_id, rows, payload)
    elif payload.action == "remove_tags":
        _apply_remove_tags(cur, user_id, rows, payload)

    return {
        "ok": True,
        "action": payload.action,
        "updated_count": len(ids),
        "corrections": corrections,
        **undo,
    }
