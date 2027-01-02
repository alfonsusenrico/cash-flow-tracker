"""The current result of captured notifications, as companions read it: one event, or several at once."""

from __future__ import annotations

import logging
from uuid import UUID

from app.db.pool import db_conn
from app.services.notification_processing import compact_result

logger = logging.getLogger(__name__)


def _read_result(conn, user_id: str, event_id: str) -> dict | None:
    """One short transaction: the lock on the event keeps its question and its transaction in step."""
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT * FROM notification_events WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, event_id))
        event = cur.fetchone()
        return compact_result(cur, event) if event else None


def read_result(user_id: str, event_id: str) -> dict | None:
    with db_conn() as conn:
        return _read_result(conn, user_id, event_id)


def read_results(user_id: str, event_ids: list[UUID]) -> dict:
    """Every owned event's result, in the order asked. One unreadable event never withholds the others."""
    results, missing, failed = [], [], []
    with db_conn() as conn:
        for event_id in map(str, dict.fromkeys(event_ids)):
            try:
                result = _read_result(conn, user_id, event_id)
            except Exception as error:
                if conn.closed:
                    raise
                logger.warning("notification_result_unreadable event=%s error=%s", event_id, type(error).__name__)
                failed.append({"event_id": event_id, "error_code": "result_unreadable"})
                continue
            if result is None:
                missing.append(event_id)
            else:
                results.append(result)
    return {"results": results, "missing": missing, "failed": failed}
