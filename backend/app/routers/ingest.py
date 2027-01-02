from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request
from pydantic import BaseModel, ConfigDict, Field

from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.i18n import language_for_user
from app.services.auth import get_current_user, get_session_user
from app.services.kakeibo import Pillar
from app.services.transaction_text import TransactionTextInput

router = APIRouter(tags=["Notification Ingestion"])


class NotificationEventIn(BaseModel):
    device_id: str = Field(..., max_length=64)
    package_name: str = Field(..., max_length=255)
    app_label: str | None = Field(default=None, max_length=100)
    notification_key: str | None = None
    notification_id: int | None = None
    channel_id: str | None = Field(default=None, max_length=100)
    category: str | None = Field(default=None, max_length=50)
    title: str | None = None
    body_text: str | None = None
    big_text: str | None = None
    sub_text: str | None = None
    summary_text: str | None = None
    post_time: datetime
    payload_hash: str = Field(..., max_length=64)
    raw_extras: dict[str, Any] | None = None
    source_version: str | None = Field(default=None, max_length=50)
    is_financial: bool | None = None
    event_class: str | None = Field(default=None, max_length=50)
    expected_amount: Decimal | None = None
    expected_direction: str | None = Field(default=None, max_length=20)
    expected_counterparty: str | None = Field(default=None, max_length=255)
    label_notes: str | None = None


class BatchNotificationIngest(BaseModel):
    events: list[NotificationEventIn] = Field(..., min_length=1, max_length=200)


class DryRunNotificationIn(BaseModel):
    event: NotificationEventIn


class NotificationResolution(TransactionTextInput):
    type: Literal["expense", "income"]
    account_id: UUID
    category_id: UUID
    amount: int | None = Field(default=None, gt=0, le=9_223_372_036_854_775_807)
    name: str | None = Field(default=None, max_length=160)
    kakeibo: Pillar | None = None


class MappingConfirmation(BaseModel):
    account_id: UUID
    question_id: UUID | None = None


class SenderConfirmation(BaseModel):
    question_id: UUID
    reply_id: UUID
    action: Literal["name", "unknown"]
    name: str | None = Field(default=None, max_length=80)


class SourcePocketConfirmation(BaseModel):
    question_id: UUID
    reply_id: UUID
    account_id: UUID


class PurposeAnswer(BaseModel):
    question_id: UUID
    reply_id: UUID
    suggestion_id: str | None = Field(default=None, max_length=16)
    text: str | None = Field(default=None, max_length=400)


class SenderAliasUpdate(BaseModel):
    name: str = Field(max_length=80)


class NotificationResultsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_ids: list[UUID] = Field(min_length=1, max_length=100)


class UnreadableResult(BaseModel):
    event_id: UUID
    error_code: str


class NotificationResultsOut(BaseModel):
    ok: bool
    results: list[dict[str, Any]]
    missing: list[UUID] = Field(description="Ids that are unknown or belong to another owner.")
    failed: list[UnreadableResult]


class NotificationLabelUpdate(BaseModel):
    is_financial: bool | None = None
    event_class: str | None = Field(default=None, max_length=50)
    expected_amount: Decimal | None = None
    expected_direction: str | None = Field(default=None, max_length=20)
    expected_counterparty: str | None = Field(default=None, max_length=255)
    label_notes: str | None = None


@router.post("/notifications")
def ingest_notifications(
    payload: BatchNotificationIngest,
    current_user: dict = Depends(get_current_user),
):
    from app.services.notification_processing import accept_event
    import psycopg

    inserted = updated = created = 0
    results = []
    for event in payload.events:
        try:
            result, accepted, transaction_count = accept_event(event.model_dump(), str(current_user["id"]))
        except psycopg.Error:
            result = {"payload_hash": event.payload_hash, "status": "failed", "error_code": "acceptance_failed"}
            accepted, transaction_count = False, 0
        results.append(result)
        inserted += int(accepted)
        updated += int(not accepted and "event_id" in result)
        created += transaction_count
    return {
        "ok": not any(result.get("error_code") == "acceptance_failed" for result in results),
        "received": len(payload.events), "inserted": inserted, "updated": updated,
        "created_transactions": created, "results": results,
    }


def dry_run_guard(request: Request):
    from app.services.notification_dry_run import dry_run_available
    if not dry_run_available() or not getattr(request.app.state, "notification_provider", None):
        raise api_error(404, ErrorCode.NOT_FOUND)
    return request.app.state.notification_provider


@router.post("/notifications/dry-run")
async def dry_run_notification(payload: DryRunNotificationIn, request: Request, current_user: dict = Depends(get_current_user)):
    from app.services.notification_dry_run import run_dry_run
    provider = dry_run_guard(request)
    result = await run_dry_run(
        provider, str(current_user["id"]), payload.event.model_dump(), account_language=language_for_user(current_user),
    )
    return {"ok": True, "result": result}


@router.post("/notifications/{event_id}/dry-run")
async def dry_run_stored_notification(event_id: UUID, request: Request, current_user: dict = Depends(get_current_user)):
    from app.services.notification_dry_run import run_dry_run, stored_event
    from app.services.notification_processing import database_operation
    provider = dry_run_guard(request)
    event = await database_operation(stored_event, str(event_id), str(current_user["id"]))
    if not event:
        raise api_error(404, ErrorCode.EVENT_NOT_FOUND)
    result = await run_dry_run(provider, str(current_user["id"]), event, account_language=language_for_user(current_user))
    return {"ok": True, "result": result}


@router.get("/notifications/{event_id}/result")
def notification_result(event_id: UUID, current_user: dict = Depends(get_current_user)):
    from app.services.notification_results import read_result

    result = read_result(str(current_user["id"]), str(event_id))
    if result is None:
        raise api_error(404, ErrorCode.EVENT_NOT_FOUND)
    return {"ok": True, "result": result}


@router.post("/notifications/results", response_model=NotificationResultsOut)
def notification_results(payload: NotificationResultsRequest, current_user: dict = Depends(get_current_user)):
    """The current results of up to 100 notifications, each as the single request returns it."""
    from app.services.notification_results import read_results

    return {"ok": True, **read_results(str(current_user["id"]), payload.event_ids)}


@router.post("/notifications/{event_id}/retry")
def retry_notification(event_id: UUID, request: Request, current_user: dict = Depends(get_current_user)):
    from app.services import notification_processing
    from app.services.notification_mapping import newer_companion_version

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM notification_events WHERE user_id = %s AND id = %s FOR UPDATE", (current_user["id"], str(event_id)))
            event = cur.fetchone()
            if not event:
                raise api_error(404, ErrorCode.EVENT_NOT_FOUND)
            result = notification_processing.compact_result(cur, event)
            if result["status"] not in notification_processing.HELD_STATES:
                raise api_error(409, ErrorCode.EVENT_NOT_RETRYABLE)
            mode = notification_processing.retry_mode(event)
            if mode is None:
                raise api_error(409, ErrorCode.AI_UNAVAILABLE)
            # An event captured by an older app build can use features of the build that retries it.
            companion = newer_companion_version(event.get("source_version"), request.headers.get("X-Companion-Version"))
            cur.execute(
                """UPDATE notification_events SET processing_state = 'queued', processing_mode = %s,
                   attempt_count = 0, processing_generation = processing_generation + 1,
                   next_attempt_at = NOW(), error_code = NULL, lease_token = NULL, lease_expires_at = NULL,
                   source_version = %s, model_reading = NULL
                   WHERE user_id = %s AND id = %s RETURNING *""",
                (mode, companion, current_user["id"], str(event_id)),
            )
            result = notification_processing.compact_result(cur, cur.fetchone())
        conn.commit()
    return {"ok": True, "result": result}


@router.post("/notifications/{event_id}/resolve")
def resolve_notification(
    event_id: UUID, payload: NotificationResolution, current_user: dict = Depends(get_current_user)
):
    from app.services.notification_processing import resolve_event

    resolution = payload.model_dump()
    if resolution["name"] is not None:
        resolution["name"] = resolution["name"].strip() or None
    return {"ok": True, "result": resolve_event(str(event_id), str(current_user["id"]), resolution)}


@router.post("/notifications/{event_id}/dismiss")
def dismiss_notification(event_id: UUID, current_user: dict = Depends(get_current_user)):
    from app.services.notification_processing import dismiss_event

    return {"ok": True, "result": dismiss_event(str(event_id), str(current_user["id"]))}


@router.post("/notifications/{event_id}/confirm-mapping")
def confirm_notification_mapping(
    event_id: UUID, payload: MappingConfirmation, current_user: dict = Depends(get_current_user)
):
    from app.services.notification_processing import confirm_mapping

    question_id = str(payload.question_id) if payload.question_id is not None else None
    return {"ok": True, "result": confirm_mapping(str(event_id), str(current_user["id"]), str(payload.account_id), question_id)}


@router.post("/notifications/{event_id}/confirm-sender")
def confirm_notification_sender(
    event_id: UUID, payload: SenderConfirmation, current_user: dict = Depends(get_current_user)
):
    from app.services.notification_processing import confirm_sender

    answer = payload.model_dump(mode="json")
    return {"ok": True, "result": confirm_sender(str(event_id), str(current_user["id"]), answer)}


@router.post("/notifications/{event_id}/answer-purpose")
async def answer_notification_purpose(
    event_id: UUID, payload: PurposeAnswer, request: Request, current_user: dict = Depends(get_current_user),
):
    from app.services.notification_processing import database_operation
    from app.services.purpose_questions import answer_purpose
    from app.services.set_aside_answers import answer_set_aside, belongs_here

    user_id = str(current_user["id"])
    # One address for every question of a notification: the phone stores and resends each answer the same way.
    asks_for_purchase = await database_operation(belongs_here, user_id, str(event_id), str(payload.question_id))
    respond = answer_set_aside if asks_for_purchase else answer_purpose
    response = await respond(
        str(event_id), user_id, payload.model_dump(mode="json"),
        getattr(request.app.state, "notification_provider", None),
    )
    return {"ok": True, **response}


@router.get("/purpose-questions")
def list_purpose_questions(
    limit: int = Query(50, ge=1, le=200), current_user: dict = Depends(get_current_user),
):
    from app.services.purpose_questions import list_open_questions

    return {"ok": True, "questions": list_open_questions(str(current_user["id"]), limit)}


@router.get("/notifications/{event_id}/source-pockets")
def get_source_pockets(event_id: UUID, current_user: dict = Depends(get_current_user)):
    from app.services.notification_source_pocket import source_options

    with db_conn() as conn:
        event = conn.execute("SELECT * FROM notification_events WHERE user_id = %s AND id = %s",
                             (current_user["id"], event_id)).fetchone()
        if not event:
            raise api_error(404, ErrorCode.EVENT_NOT_FOUND)
        with conn.cursor() as cur:
            result = source_options(cur, event)
    return {"ok": True, "result": result}


@router.post("/notifications/{event_id}/confirm-source-pocket")
def confirm_notification_source_pocket(
    event_id: UUID, payload: SourcePocketConfirmation, current_user: dict = Depends(get_current_user),
):
    from app.services.notification_processing import confirm_source_pocket

    return {"ok": True, "result": confirm_source_pocket(
        str(event_id), str(current_user["id"]), payload.model_dump(mode="json"),
    )}


@router.get("/sender-aliases")
def list_sender_aliases(current_user: dict = Depends(get_current_user)):
    with db_conn() as conn:
        rows = conn.execute(
            """SELECT al.*, a.name AS account_name, p.name AS parent_name
               FROM notification_sender_aliases al
               JOIN accounts a ON a.id = al.receiving_account_id AND a.user_id = al.user_id
               LEFT JOIN accounts p ON p.id = a.parent_id AND p.user_id = a.user_id
               WHERE al.user_id = %s ORDER BY al.created_at DESC, al.id""",
            (current_user["id"],),
        ).fetchall()
    return {"ok": True, "aliases": [{
        "id": str(row["id"]), "institution": row["institution"], "mask": row["mask_display"],
        "name": row["sender_name"], "state": row["state"], "account_id": str(row["receiving_account_id"]),
        "account": f"{row['parent_name']} · {row['account_name']}" if row["parent_name"] else row["account_name"],
    } for row in rows]}


@router.patch("/sender-aliases/{alias_id}")
def update_sender_alias(alias_id: UUID, payload: SenderAliasUpdate, current_user: dict = Depends(get_current_user)):
    from app.services.notification_sender import validate_sender_name

    name = validate_sender_name(payload.name)
    with db_conn() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"notification:{current_user['id']}",))
        updated = conn.execute(
            """UPDATE notification_sender_aliases SET sender_name = %s, state = 'active', updated_at = NOW()
               WHERE user_id = %s AND id = %s RETURNING id""",
            (name, current_user["id"], str(alias_id)),
        ).fetchone()
        if not updated:
            raise api_error(404, ErrorCode.SENDER_ALIAS_NOT_FOUND)
        conn.commit()
    return {"ok": True}


@router.delete("/sender-aliases/{alias_id}")
def delete_sender_alias(alias_id: UUID, current_user: dict = Depends(get_current_user)):
    with db_conn() as conn:
        conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"notification:{current_user['id']}",))
        deleted = conn.execute(
            "DELETE FROM notification_sender_aliases WHERE user_id = %s AND id = %s RETURNING id",
            (current_user["id"], str(alias_id)),
        ).fetchone()
        if not deleted:
            raise api_error(404, ErrorCode.SENDER_ALIAS_NOT_FOUND)
        conn.commit()
    return {"ok": True}


@router.get("/aliases")
def list_notification_aliases(current_user: dict = Depends(get_current_user)):
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT al.id, al.institution, al.name_display, al.account_id, al.source, al.created_at,
                          a.name AS account_name, p.name AS parent_name
                   FROM notification_account_aliases al
                   JOIN accounts a ON a.id = al.account_id AND a.user_id = al.user_id
                   LEFT JOIN accounts p ON p.id = a.parent_id AND p.user_id = a.user_id
                   WHERE al.user_id = %s ORDER BY al.created_at DESC""",
                (current_user["id"],),
            )
            rows = cur.fetchall()
    return {"ok": True, "aliases": [{
        "id": str(row["id"]), "institution": row["institution"], "name": row["name_display"],
        "account_id": str(row["account_id"]),
        "account": f"{row['parent_name']} · {row['account_name']}" if row["parent_name"] else row["account_name"],
        "source": row["source"], "created_at": row["created_at"].isoformat(),
    } for row in rows]}


@router.delete("/aliases/{alias_id}")
def delete_notification_alias(alias_id: UUID, current_user: dict = Depends(get_current_user)):
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM notification_account_aliases WHERE user_id = %s AND id = %s RETURNING id",
                (current_user["id"], str(alias_id)),
            )
            deleted = cur.fetchone()
        conn.commit()
    if not deleted:
        raise api_error(404, ErrorCode.ALIAS_NOT_FOUND)
    return {"ok": True}


@router.get("/account-links")
def list_account_links(account_id: UUID | None = None, current_user: dict = Depends(get_session_user)):
    """The owner's active account links, optionally for one account (reconcile-linked-account-reports D6)."""
    from app.services.account_links import list_links

    with db_conn() as conn:
        with conn.cursor() as cur:
            links = list_links(cur, current_user["id"], str(account_id) if account_id else None)
    return {"ok": True, "links": links}


@router.delete("/account-links/{link_id}")
def stop_account_link(link_id: UUID, current_user: dict = Depends(get_session_user)):
    """"Lepaskan": the link stops matching; reports it skipped earlier stay listed in Tinjau."""
    from app.services.account_links import stop_link

    with db_conn() as conn:
        with conn.cursor() as cur:
            stop_link(cur, current_user["id"], str(link_id))
        conn.commit()
    return {"ok": True}


class TestSessionStart(BaseModel):
    duration_minutes: int = Field(..., ge=15, le=360)


class TestSessionLabel(BaseModel):
    test_case: str | None = Field(default=None, max_length=8)
    label_notes: str | None = Field(default=None, max_length=400)


@router.get("/test-sessions")
def list_test_sessions(current_user: dict = Depends(get_session_user)):
    """The owner's Sesi uji sessions, newest first, with their capture counts (notification-test-session D5)."""
    from app.services.test_sessions import list_sessions

    with db_conn() as conn:
        with conn.cursor() as cur:
            return {"ok": True, "sessions": list_sessions(cur, current_user["id"])}


@router.get("/test-sessions/current")
def current_test_session(current_user: dict = Depends(get_session_user)):
    """The running session for the banner, or null."""
    from app.services.test_sessions import current_session

    with db_conn() as conn:
        with conn.cursor() as cur:
            return {"ok": True, "session": current_session(cur, current_user["id"])}


@router.post("/test-sessions")
def start_test_session(payload: TestSessionStart, current_user: dict = Depends(get_session_user)):
    from app.services.test_sessions import start_session

    with db_conn() as conn:
        with conn.cursor() as cur:
            session = start_session(cur, current_user["id"], payload.duration_minutes)
        conn.commit()
    return {"ok": True, "session": session}


@router.post("/test-sessions/{session_id}/end")
def end_test_session(session_id: UUID, current_user: dict = Depends(get_session_user)):
    from app.services.test_sessions import end_session

    with db_conn() as conn:
        with conn.cursor() as cur:
            session = end_session(cur, current_user["id"], str(session_id))
        conn.commit()
    return {"ok": True, "session": session}


@router.get("/test-sessions/{session_id}/events")
def test_session_events(session_id: UUID, current_user: dict = Depends(get_session_user)):
    from app.services.test_sessions import session_events

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            return {"ok": True, "events": session_events(cur, current_user["id"], str(session_id))}


@router.patch("/test-sessions/{session_id}/events/{event_id}")
def label_test_session_event(
    session_id: UUID, event_id: UUID, payload: TestSessionLabel, current_user: dict = Depends(get_session_user),
):
    from app.services.test_sessions import label_event

    with db_conn() as conn:
        with conn.cursor() as cur:
            event = label_event(cur, current_user["id"], str(session_id), str(event_id), payload.model_dump(exclude_unset=True))
        conn.commit()
    return {"ok": True, "event": event}


@router.get("/test-sessions/{session_id}/export.csv")
def export_test_session(session_id: UUID, current_user: dict = Depends(get_session_user)):
    from fastapi.responses import Response
    from app.services.test_sessions import export_csv

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            body = export_csv(cur, current_user["id"], str(session_id))
    return Response(
        content=body, media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="sesi-uji-{session_id}.csv"', "Cache-Control": "no-store"},
    )


@router.delete("/test-sessions/{session_id}")
def delete_test_session(session_id: UUID, current_user: dict = Depends(get_session_user)):
    from app.services.test_sessions import delete_session_data

    with db_conn() as conn:
        with conn.cursor() as cur:
            delete_session_data(cur, current_user["id"], str(session_id))
        conn.commit()
    return {"ok": True}


@router.get("/notifications")
def list_ingested_notifications(
    package_name: str | None = None,
    is_financial: bool | None = None,
    event_class: str | None = None,
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    current_user: dict = Depends(get_current_user),
):
    """
    List captured notification events for inspection, labeling, and parser testing.
    """
    user_id = current_user["id"]
    conditions = ["user_id = %s"]
    params: list[Any] = [user_id]

    if package_name:
        conditions.append("package_name = %s")
        params.append(package_name)
    if is_financial is not None:
        conditions.append("is_financial = %s")
        params.append(is_financial)
    if event_class:
        conditions.append("event_class = %s")
        params.append(event_class)

    where_clause = " AND ".join(conditions)

    count_query = f"SELECT COUNT(*) AS total FROM notification_events WHERE {where_clause}"
    select_query = f"""
        SELECT 
            id, device_id, package_name, app_label,
            notification_id, channel_id, category,
            title, body_text, big_text, sub_text, summary_text,
            post_time, captured_at, payload_hash, raw_extras, source_version,
            is_financial, event_class, expected_amount, expected_direction,
            expected_counterparty, label_notes, labelled_at, processing_state, error_code,
            attempt_count, provider, model, prompt_version
        FROM notification_events
        WHERE {where_clause}
        ORDER BY post_time DESC
        LIMIT %s OFFSET %s
    """

    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(count_query, tuple(params))
            total = cur.fetchone()["total"]

            cur.execute(select_query, tuple(params + [limit, offset]))
            rows = cur.fetchall()

    events = []
    for r in rows:
        events.append({
            "id": str(r["id"]),
            "device_id": r["device_id"],
            "package_name": r["package_name"],
            "app_label": r["app_label"],
            "notification_id": r["notification_id"],
            "channel_id": r["channel_id"],
            "category": r["category"],
            "title": r["title"],
            "body_text": r["body_text"],
            "big_text": r["big_text"],
            "sub_text": r["sub_text"],
            "summary_text": r["summary_text"],
            "post_time": r["post_time"].isoformat(),
            "captured_at": r["captured_at"].isoformat(),
            "payload_hash": r["payload_hash"],
            "raw_extras": r["raw_extras"],
            "source_version": r["source_version"],
            "is_financial": r["is_financial"],
            "event_class": r["event_class"],
            "expected_amount": float(r["expected_amount"]) if r["expected_amount"] is not None else None,
            "expected_direction": r["expected_direction"],
            "expected_counterparty": r["expected_counterparty"],
            "label_notes": r["label_notes"],
            "labelled_at": r["labelled_at"].isoformat() if r["labelled_at"] else None,
            "processing_state": r.get("processing_state"),
            "error_code": r.get("error_code"),
            "attempt_count": r.get("attempt_count", 0),
            "provider": r.get("provider"),
            "model": r.get("model"),
            "prompt_version": r.get("prompt_version"),
        })

    return {
        "ok": True,
        "total": total,
        "limit": limit,
        "offset": offset,
        "events": events,
    }


@router.patch("/notifications/{event_id}/label")
def update_notification_label(
    event_id: UUID,
    label: NotificationLabelUpdate,
    current_user: dict = Depends(get_current_user),
):
    """
    Update label classification for a specific notification event.
    """
    user_id = current_user["id"]
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE notification_events
                SET is_financial = COALESCE(%s, is_financial),
                    event_class = COALESCE(%s, event_class),
                    expected_amount = COALESCE(%s, expected_amount),
                    expected_direction = COALESCE(%s, expected_direction),
                    expected_counterparty = COALESCE(%s, expected_counterparty),
                    label_notes = COALESCE(%s, label_notes),
                    labelled_at = NOW(),
                    updated_at = NOW()
                WHERE id = %s AND user_id = %s
                RETURNING id
                """,
                (
                    label.is_financial, label.event_class, label.expected_amount,
                    label.expected_direction, label.expected_counterparty, label.label_notes,
                    str(event_id), user_id
                ),
            )
            updated = cur.fetchone()
            if not updated:
                raise api_error(404, ErrorCode.EVENT_NOT_FOUND)
        conn.commit()

    return {"ok": True, "event_id": str(event_id)}
