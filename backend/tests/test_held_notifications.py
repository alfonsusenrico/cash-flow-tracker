"""Held notifications in Tinjau, their badge count and their dismissal. All data is synthetic."""
from uuid import uuid4

import pytest

from app.services import notification_processing as processing
from signed_in import signed_in
from test_notification_processing_database import (  # noqa: F401 - fixtures
    count_transactions, enable_ai, ingest, notification, notification_owner,
)

GOPAY = "com.gojek.gopay"
UNPROVEN = "Rp45.000 untuk Kedai Contoh"
UNNAMED_POCKET = "You've paid Rp125.000 to Kedai Awan."


def hold(client, text=UNPROVEN, package=GOPAY, *, state="needs_review", **extra):
    result = ingest(client, {**notification(text, package), **extra})["results"][0]
    assert result["status"] == state, result
    return result


def set_event(event_id, assignments):
    from app.db.pool import db_conn

    with db_conn() as conn:
        conn.execute(f"UPDATE notification_events SET {assignments} WHERE id = %s", (event_id,))
        conn.commit()


def event_row(event_id):
    from app.db.pool import db_conn

    with db_conn() as conn:
        return conn.execute("SELECT * FROM notification_events WHERE id = %s", (event_id,)).fetchone()


def queue(client):
    return client.get("/api/review/queue").json()


def dismiss(client, event_id):
    return client.post(f"/api/ingest/notifications/{event_id}/dismiss")


def as_other_user(owner_id=None):
    from app.main import app
    from app.services.auth import get_current_user

    app.dependency_overrides[get_current_user] = signed_in({"id": owner_id or str(uuid4()), "name": "Lain", "currency": "IDR"})


# The queue and the badge

def test_held_notification_is_listed_with_its_reason_and_counted(client, notification_owner):
    event_id = hold(client)["event_id"]
    data, summary = queue(client), client.get("/api/review/summary").json()
    [item] = data["held"]
    assert (item["event_id"], item["state"], item["reason"], item["retrying"]) == (
        event_id, "needs_review", "settlement_unproven", False)
    assert (item["app"], item["text"], item["amount"], item["direction"]) == ("GoPay", UNPROVEN, 45_000, None)
    assert item["at"].startswith("2026-09-28T10:15:27")
    # The event keeps the deterministic mode it was captured with, so it can be retried without the model.
    assert item["actions"] == ["retry", "record", "dismiss"]
    assert (data["counts"]["held"], data["counts"]["retrying"], data["counts"]["attention"]) == (1, 0, 1)
    assert (summary["held"], summary["attention"]) == (1, 1)


def test_report_figures_do_not_count_held_notifications(client, notification_owner):
    from app.db.pool import db_conn
    from app.services.monthly_report import review_counts

    hold(client)
    with db_conn() as conn, conn.cursor() as cur:
        assert review_counts(cur, notification_owner["user_id"])["attention"] == 0
    assert client.get("/api/transactions?waiting=true").json()["total"] == 0


def test_source_pocket_question_is_offered_without_manual_recording(client, notification_owner):
    result = hold(client, UNNAMED_POCKET, "com.jago.digitalbanking", state="needs_confirmation", source_version="1.9.0")
    [item] = queue(client)["held"]
    assert item["confirmation"] == result["confirmation"]
    assert item["confirmation"]["type"] == "source_pocket"
    assert item["actions"] == ["retry", "dismiss"]
    refused = client.post(f"/api/ingest/notifications/{item['event_id']}/resolve", json={
        "type": "expense", "account_id": notification_owner["main"], "category_id": notification_owner["expense"]})
    assert refused.status_code == 409


def test_broker_trade_is_not_offered_for_manual_recording(client, notification_owner):
    trade = notification("Pembelian 4 lot CNTH match di harga Rp3.340", "com.stockbit.android")
    event_id = ingest(client, trade)["results"][0]["event_id"]
    set_event(event_id, "processing_state = 'needs_review', error_code = 'broker_position_missing', transaction_id = NULL")
    [item] = queue(client)["held"]
    assert (item["actions"], item["amount"]) == (["retry", "dismiss"], 1_336_000)


@pytest.mark.parametrize(("assignments", "retrying"), [
    ("attempt_count = 1, next_attempt_at = NOW() + INTERVAL '2 minutes'", True),
    ("attempt_count = 1, next_attempt_at = NOW() - INTERVAL '2 minutes'", True),
    ("attempt_count = 8, next_attempt_at = NOW() + INTERVAL '2 minutes'", False),
    ("attempt_count = 1, next_attempt_at = NULL", False),
    ("attempt_count = 1, next_attempt_at = NOW(), created_at = NOW() - INTERVAL '49 hours'", False),
    ("attempt_count = 1, next_attempt_at = NOW() + INTERVAL '3 hours', created_at = NOW() - INTERVAL '46 hours'", False),
])
def test_failed_event_counts_only_when_the_worker_gave_up(client, notification_owner, assignments, retrying):
    event_id = hold(client)["event_id"]
    set_event(event_id, "processing_state = 'failed', error_code = 'database_unavailable', " + assignments)
    data, summary = queue(client), client.get("/api/review/summary").json()
    assert data["held"][0]["retrying"] is retrying
    expected = 0 if retrying else 1
    assert (summary["attention"], summary["held"], data["counts"]["attention"]) == (expected, expected, expected)
    assert (data["counts"]["held"], data["counts"]["retrying"]) == (expected, 1 - expected)


@pytest.mark.parametrize("available", [True, False])
def test_failed_model_event_waits_only_while_the_model_is_available(client, notification_owner, monkeypatch, available):
    event_id = hold(client)["event_id"]
    set_event(event_id, """processing_state = 'failed', processing_mode = 'ai', error_code = 'provider_timeout',
                           attempt_count = 1, next_attempt_at = NOW()""")
    if available:
        enable_ai(monkeypatch)
    [item] = queue(client)["held"]
    assert item["retrying"] is available
    assert ("retry" in item["actions"]) is available
    status = client.post(f"/api/ingest/notifications/{event_id}/retry").status_code
    assert status == (200 if available else 409)


def test_second_observation_is_not_held(client, notification_owner):
    event_id = hold(client)["event_id"]
    set_event(event_id, "provenance_kind = 'duplicate_observation'")
    data = queue(client)
    assert data["held"] == [] and data["counts"]["held"] == 0


def test_other_owner_sees_nothing(client, notification_owner):
    event_id = hold(client)["event_id"]
    as_other_user()
    data = queue(client)
    assert data["held"] == [] and data["counts"]["attention"] == 0
    assert client.get("/api/review/summary").json()["held"] == 0
    assert dismiss(client, event_id).status_code == 404
    assert event_row(event_id)["processing_state"] == "needs_review"


# Dismissing

@pytest.mark.parametrize("state", ["needs_review", "failed", "needs_confirmation"])
def test_dismiss_closes_a_held_event_and_records_nothing(client, notification_owner, state):
    event_id = hold(client)["event_id"]
    set_event(event_id, f"processing_state = '{state}', attempt_count = 1, next_attempt_at = NOW()")
    first, second = dismiss(client, event_id), dismiss(client, event_id)
    assert first.status_code == second.status_code == 200
    assert first.json() == second.json()
    assert (first.json()["result"]["status"], first.json()["result"]["error_code"]) == ("ignored", "owner_dismissed")
    assert count_transactions(notification_owner) == 0
    assert processing.claim_event() is None
    assert queue(client)["held"] == [] and client.get("/api/review/summary").json()["attention"] == 0


def test_answers_after_a_dismissal_are_refused(client, notification_owner):
    result = hold(client, UNNAMED_POCKET, "com.jago.digitalbanking", state="needs_confirmation", source_version="1.9.0")
    event_id = result["event_id"]
    assert dismiss(client, event_id).status_code == 200
    answer = client.post(f"/api/ingest/notifications/{event_id}/confirm-source-pocket", json={
        "question_id": result["confirmation"]["question_id"], "reply_id": str(uuid4()), "account_id": notification_owner["main"]})
    resolve = client.post(f"/api/ingest/notifications/{event_id}/resolve", json={
        "type": "expense", "account_id": notification_owner["main"], "category_id": notification_owner["expense"]})
    retry = client.post(f"/api/ingest/notifications/{event_id}/retry")
    assert [answer.status_code, resolve.status_code, retry.status_code] == [409, 409, 409]
    assert event_row(event_id)["processing_state"] == "ignored" and count_transactions(notification_owner) == 0


@pytest.mark.parametrize("state", ["recorded", "ignored", "queued", "processing"])
def test_only_a_held_event_can_be_dismissed(client, notification_owner, state):
    if state == "recorded":
        event_id = ingest(client, notification())["results"][0]["event_id"]
    else:
        event_id = hold(client)["event_id"]
        set_event(event_id, f"processing_state = '{state}'")
    before = event_row(event_id)
    response = dismiss(client, event_id)
    assert response.status_code == 409 and response.json()["detail"]["code"] == "event_not_dismissable"
    assert event_row(event_id) == before


def test_resubmitted_notification_stays_dismissed(client, notification_owner):
    payload = notification(UNPROVEN, GOPAY)
    event_id = ingest(client, payload)["results"][0]["event_id"]
    dismiss(client, event_id)
    again = ingest(client, payload)
    assert again["inserted"] == 0
    assert (again["results"][0]["status"], again["results"][0]["event_id"]) == ("ignored", event_id)
