"""Notifications held without a ledger row, for Tinjau and its badge (fix-notification-trust D10, D12).

The queue lists them and the ingest endpoints answer them, exactly as the phone does.
"""
from __future__ import annotations

from typing import Any

from app.services.notification_evidence import SUPPORTED_PACKAGES, collect_facts, notification_text, requires_source_pocket
from app.services.notification_processing import (
    AUTOMATIC_RETRY_HORIZON_HOURS, HELD_STATES, MAX_AUTOMATIC_ATTEMPTS, compact_result, retry_mode, source_event,
)
from app.services.notification_resolution import INSTITUTION_LABELS
from app.services.seen_twice import SEEN_TWICE_SQL

HELD_LIMIT = 200

HELD_SQL = f"""
    n.user_id = %(user_id)s AND n.processing_state = ANY(%(states)s) AND n.transaction_id IS NULL
    AND ({SEEN_TWICE_SQL}) IS NOT TRUE
"""
# The worker's own retry rule: an attempt is left, and the next one falls inside the retry window.
RETRYING_SQL = f"""
    (n.processing_state = 'failed' AND n.attempt_count < {MAX_AUTOMATIC_ATTEMPTS}
     AND GREATEST(n.next_attempt_at, NOW()) < n.created_at + INTERVAL '{AUTOMATIC_RETRY_HORIZON_HOURS} hours'
     AND n.next_attempt_at IS NOT NULL AND (n.processing_mode = 'deterministic' OR %(ai_available)s))
"""


def _parameters(user_id: str) -> dict[str, Any]:
    ai_available = retry_mode({"processing_mode": "ai"}) is not None
    return {"user_id": user_id, "states": list(HELD_STATES), "ai_available": ai_available}


def held_counts(cur, user_id: str) -> dict[str, int]:
    """`held` needs the owner; `retrying` is still tried again without them."""
    cur.execute(
        f"""SELECT COUNT(*) FILTER (WHERE NOT retrying) AS held, COUNT(*) FILTER (WHERE retrying) AS retrying
            FROM (SELECT COALESCE({RETRYING_SQL}, FALSE) AS retrying FROM notification_events n WHERE {HELD_SQL}) h""",
        _parameters(user_id),
    )
    row = cur.fetchone()
    return {"held": int(row["held"]), "retrying": int(row["retrying"])}


def _actions(event: dict, facts) -> list[str]:
    """What the ingest endpoints accept for this event, in the order Tinjau offers it."""
    actions = []
    if retry_mode(event):
        actions.append("retry")
    question = event.get("active_question") or {}
    waits_for_pocket = (
        question.get("type") == "source_pocket"
        or event.get("error_code") == "source_pocket_confirmation_required"
        or (requires_source_pocket(facts) and not event.get("source_pocket_resolution"))
    )
    # A broker trade states a price per share, which manual recording would book as the amount.
    if not waits_for_pocket and not facts.parsed.investment_action:
        actions.append("record")
    actions.append("dismiss")
    return actions


def _held_item(cur, event: dict) -> dict[str, Any]:
    source = source_event(event)
    facts = collect_facts(source)
    result = compact_result(cur, event)
    package = str(event["package_name"]).lower()
    institution = SUPPORTED_PACKAGES.get(package)
    return {
        "event_id": str(event["id"]),
        "state": event["processing_state"],
        "retrying": bool(event["retrying"]),
        "app": INSTITUTION_LABELS.get(institution) or event.get("app_label") or event["package_name"],
        "at": event["post_time"].isoformat(),
        "text": notification_text(event),
        "amount": facts.parsed.amount if facts.parsed.investment_action else facts.amount,
        "direction": facts.direction,
        "reason": event.get("error_code"),
        "confirmation": result.get("confirmation"),
        "mapping_proposal": result.get("mapping_proposal"),
        "actions": _actions(event, facts),
    }


def held_items(cur, user_id: str) -> list[dict[str, Any]]:
    cur.execute(
        f"""SELECT n.*, COALESCE({RETRYING_SQL}, FALSE) AS retrying FROM notification_events n
            WHERE {HELD_SQL} ORDER BY n.post_time DESC, n.id LIMIT {HELD_LIMIT}""",
        _parameters(user_id),
    )
    return [_held_item(cur, event) for event in cur.fetchall()]
