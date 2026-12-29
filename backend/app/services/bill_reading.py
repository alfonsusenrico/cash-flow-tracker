"""Reads photos of a shared bill with the model and stores what is printed for the owner to check (split-bill D3).

The model only copies what is on paper. It never splits or adds, and its text reaches nothing but the bill.
Photos, prompt and reply are never logged.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import date, timedelta
from functools import cache
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from app.core.config import settings
from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.services.split_bill_photos import photo_file, photo_rows
from app.services.split_people import clean_text
from app.services.split_shares import DEFAULT_SPREAD, DISCOUNT, OTHER

logger = logging.getLogger(__name__)

PROMPT_VERSION = "bill-reading-1"
READING_MAX_OUTPUT_TOKENS = 8192
# Inside nginx's 60 seconds, so the owner gets our answer and not a gateway error.
READING_TIMEOUT = 45
DAILY_READ_LIMIT = 30
# A read whose process died is not waited for.
STALE_READ_SECONDS = 90
LINE_LIMIT = 100
CHARGE_LIMIT = 20
AMOUNT_LIMIT = 1_000_000_000


class ReadLine(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    name: str = Field(max_length=300)
    quantity: float = Field(gt=0, le=99_999)
    amount: int = Field(ge=0, le=AMOUNT_LIMIT)


class ReadCharge(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    kind: Literal["tax", "service", "delivery", "discount", "other"]
    label: str = Field(max_length=300)
    amount: int = Field(ge=-AMOUNT_LIMIT, le=AMOUNT_LIMIT)
    included: bool


class BillReading(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    is_bill: bool
    merchant: str | None = Field(max_length=300)
    date: str | None = Field(max_length=40)
    lines: list[ReadLine] = Field(max_length=LINE_LIMIT)
    charges: list[ReadCharge] = Field(max_length=CHARGE_LIMIT)
    total: int | None = Field(ge=0, le=AMOUNT_LIMIT)


@cache
def reading_prompt() -> str:
    return Path(__file__).with_name("prompts").joinpath("bill_reading.md").read_text(encoding="utf-8")


def read_date(value: str | None, today: date) -> date | None:
    """A printed date that can be this bill's; a misread one is dropped rather than stored."""
    try:
        printed = date.fromisoformat(value or "")
    except ValueError:
        return None
    return printed if today - timedelta(days=366) <= printed <= today + timedelta(days=1) else None


def bill_content(reading: BillReading) -> dict:
    """Lines and charges as a bill stores them: signs by kind, readable names, the default way to spread."""
    lines = [
        {"name": clean_text(line.name)[:120] or "?", "quantity": max(round(line.quantity, 3), 0.001), "amount": line.amount}
        for line in reading.lines
    ]
    charges = []
    for charge in reading.charges:
        if not charge.amount:
            continue
        amount = charge.amount if charge.kind == OTHER else abs(charge.amount)
        charges.append({
            "kind": charge.kind, "label": clean_text(charge.label)[:60],
            "amount": -amount if charge.kind == DISCOUNT else amount,
            "spread": DEFAULT_SPREAD[charge.kind], "included": charge.included and charge.kind != DISCOUNT,
        })
    return {"lines": lines, "charges": charges, "total": reading.total or None,
            "title": clean_text(reading.merchant)[:120]}


def reading_unavailable(provider) -> bool:
    from app.services.openai_notification_provider import configuration_error

    return provider is None or configuration_error(settings) is not None


def start_reading(user_id: str, bill_id: str, replace: bool, model: str) -> dict:
    """Claim the bill's one read at a time and today's budget, and load the photos."""
    with db_conn() as conn, conn.cursor() as cur:
        # Serialises the account's reads, so two at once cannot both take the last one of the day.
        cur.execute("SELECT id FROM users WHERE id = %s FOR UPDATE", (user_id,))
        cur.execute("SELECT version FROM split_bills WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, bill_id))
        bill = cur.fetchone()
        if not bill:
            raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
        cur.execute("SELECT EXISTS (SELECT 1 FROM split_bill_lines WHERE bill_id = %s) AS has_lines", (bill_id,))
        if cur.fetchone()["has_lines"] and not replace:
            raise api_error(409, ErrorCode.SPLIT_BILL_HAS_ITEMS)
        photos = photo_rows(cur, user_id, bill_id)
        if not photos:
            raise api_error(422, ErrorCode.SPLIT_BILL_NO_PHOTOS)
        cur.execute(
            """SELECT COUNT(*) FILTER (WHERE started_at > NOW() - INTERVAL '1 day') AS today,
                      BOOL_OR(bill_id = %s AND finished_at IS NULL
                              AND started_at > NOW() - make_interval(secs => %s)) AS running
               FROM split_bill_reads WHERE user_id = %s""",
            (bill_id, STALE_READ_SECONDS, user_id),
        )
        reads = cur.fetchone()
        if reads["running"]:
            raise api_error(409, ErrorCode.SPLIT_BILL_READING)
        if reads["today"] >= DAILY_READ_LIMIT:
            raise api_error(429, ErrorCode.SPLIT_BILL_READ_LIMIT, {"limit": DAILY_READ_LIMIT})
        try:
            content = [photo_file(row["path"]).read_bytes() for row in photos]
        except OSError:
            raise api_error(422, ErrorCode.SPLIT_BILL_NO_PHOTOS) from None
        cur.execute(
            """INSERT INTO split_bill_reads (user_id, bill_id, model, prompt_version) VALUES (%s, %s, %s, %s)
               RETURNING id""",
            (user_id, bill_id, model[:50], PROMPT_VERSION),
        )
        read_id = str(cur.fetchone()["id"])
        conn.commit()
    return {"id": read_id, "version": bill["version"], "photos": content}


def finish_reading(user_id: str, bill_id: str, read: dict, outcome: str, usage: dict | None, content: dict | None,
                   printed_date: date | None) -> str:
    """Record the outcome and store what was read, unless the bill was edited meanwhile."""
    from app.services.split_bills import store_reading

    with db_conn() as conn, conn.cursor() as cur:
        if content is not None and not store_reading(cur, user_id, bill_id, read["version"], content, printed_date):
            outcome = "bill_changed"
        cur.execute(
            """UPDATE split_bill_reads SET finished_at = NOW(), outcome = %s, input_tokens = %s, output_tokens = %s
               WHERE id = %s""",
            (outcome[:50], (usage or {}).get("input_tokens"), (usage or {}).get("output_tokens"), read["id"]),
        )
        conn.commit()
    return outcome


async def read_bill(user_id: str, bill_id: str, provider, *, replace: bool, today: date) -> None:
    from app.services.notification_processing import database_operation
    from app.services.openai_notification_provider import ProviderError

    if reading_unavailable(provider):
        raise api_error(503, ErrorCode.SPLIT_BILL_AI_UNAVAILABLE)
    read = await database_operation(start_reading, user_id, bill_id, replace, provider.model)
    started = time.monotonic()
    outcome, content, printed_date, usage = "failed", None, None, None
    try:
        async with asyncio.timeout(READING_TIMEOUT):
            reading = await provider.read_bill(read["photos"], prompt=reading_prompt())
        usage = provider.last_usage
        if reading.is_bill and reading.lines:
            outcome, content = "ok", bill_content(reading)
            printed_date = read_date(reading.date, today)
        else:
            outcome = "not_a_bill"
    except ProviderError as error:
        outcome, usage = error.code, provider.last_usage
    except TimeoutError:
        outcome = "provider_timeout"
    finally:
        # Also when the browser gave up: the read must not stay open.
        outcome = await asyncio.shield(
            database_operation(finish_reading, user_id, bill_id, read, outcome, usage, content, printed_date))
        logger.info("Bill reading bill=%s outcome=%s photos=%d ms=%d", bill_id, outcome, len(read["photos"]),
                    int((time.monotonic() - started) * 1000))
    if outcome == "bill_changed":
        raise api_error(409, ErrorCode.SPLIT_BILL_CHANGED)
    if outcome == "not_a_bill":
        raise api_error(422, ErrorCode.SPLIT_BILL_NOT_A_BILL)
    if outcome != "ok":
        raise api_error(502, ErrorCode.SPLIT_BILL_READ_FAILED)
