"""Recognising a repeated request (fix-money-integrity D9).

A client sends one idempotency key per submission and repeats it when a response is lost. The row that
carries the key also keeps a fingerprint of the request, so a repeat returns the original result and a key
reused for something else is refused. The stored row itself is not compared: its owner may have edited it.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from hashlib import sha256
from typing import Any

from pydantic import BaseModel

from app.errors import ErrorCode, api_error

# transactions.idempotency_key holds 128 characters, including the leg suffix.
LEG_KEY_BASE_LENGTH = 118


def leg_keys(idempotency_key: str) -> tuple[str, str]:
    """The keys of a movement's outbound and inbound legs, the same for writing and for looking them up."""
    base = idempotency_key[:LEG_KEY_BASE_LENGTH]
    return f"{base}:out", f"{base}:in"


def _canonical(value: Any) -> str:
    if isinstance(value, datetime):
        return (value.astimezone(timezone.utc) if value.tzinfo else value).isoformat()
    return str(value)


def request_fingerprint(payload: BaseModel) -> str:
    """The same for two requests that ask for the same record, whatever their key or time zone."""
    content = payload.model_dump(exclude={"idempotency_key"}, exclude_defaults=True)
    return sha256(json.dumps(content, sort_keys=True, default=_canonical).encode()).hexdigest()


def lock_submission(cur, user_id: str, idempotency_key: str) -> None:
    """Make a repeat wait for the request it repeats, so it finds the committed row instead of racing it."""
    cur.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"submission:{user_id}:{idempotency_key}",),
    )


def ensure_same_request(row: dict[str, Any], fingerprint: str, *, matches_without_fingerprint: bool) -> None:
    """Refuse a key that belongs to another request. Rows recorded before fingerprints were kept have none."""
    stored = row.get("request_fingerprint")
    same_request = stored == fingerprint if stored else matches_without_fingerprint
    if not same_request:
        raise api_error(409, ErrorCode.IDEMPOTENCY_MISMATCH)
