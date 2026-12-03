"""Deleting transactions/movements clears linked purpose active_question rows,
and V60 cleans up previously orphaned purpose questions (fix-ledger-dates-and-stale-questions).

All names, IDs, and amounts are synthetic.
"""
from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

from test_cycle_summary import make_owner, owner, unlimited_rate_limits  # noqa: F401 - fixtures
from test_ledger_saving_flow import saver  # noqa: F401 - fixtures


def _insert_purpose_event(saver, transaction_id: str | None, movement_id: str | None = None) -> str:
    event_id = str(uuid4())
    question = {
        "type": "purpose",
        "question_id": str(uuid4()),
        "transaction_id": transaction_id or str(uuid4()),
        "amount": 50_000,
        "currency": "IDR",
        "direction": "expense",
        "prompt": "Untuk apa pembayaran ini?",
        "allows_text": True,
        "suggestions": [],
    }
    snapshot = {
        "type": "expense",
        "amount": 50_000,
        "currency": "IDR",
        "description": "Contoh",
        "source": "BCA",
    }
    saver.db(
        """
        INSERT INTO notification_events (
            id, user_id, device_id, package_name, app_label, post_time,
            payload_hash, processing_state, transaction_id, movement_id,
            result_key, result_snapshot, active_question
        )
        VALUES (%s, %s, 'synthetic-dev', 'com.bca', 'BCA', NOW(), %s, 'recorded', %s, %s, %s, %s::jsonb, %s::jsonb)
        """,
        (
            event_id,
            saver.user_id,
            f"hash-{event_id}",
            transaction_id,
            movement_id,
            f"notification:{event_id}",
            json.dumps(snapshot),
            json.dumps(question),
        ),
    )
    return event_id


def _active_question(saver, event_id: str):
    from app.db.pool import db_conn

    with db_conn() as conn:
        row = conn.execute(
            "SELECT transaction_id, active_question FROM notification_events WHERE id = %s AND user_id = %s",
            (event_id, saver.user_id),
        ).fetchone()
    return row


def test_deleting_transaction_clears_linked_purpose_question(saver):
    tx_id = saver.expense(50_000, "makan")
    event_id = _insert_purpose_event(saver, tx_id)

    response = saver.session.delete(f"/api/transactions/{tx_id}")
    assert response.status_code == 200, response.text

    after = _active_question(saver, event_id)
    assert after["transaction_id"] is None
    assert after["active_question"] is None


def test_deleting_movement_clears_linked_purpose_question(saver):
    moved = saver.move("bank", "wallet", 100_000)
    movement_id = moved["movement_id"]
    outbound_id = moved["expense_transaction_id"]
    event_id = _insert_purpose_event(saver, outbound_id, movement_id=movement_id)

    response = saver.session.delete(f"/api/movements/{movement_id}")
    assert response.status_code == 200, response.text

    after = _active_question(saver, event_id)
    assert after["transaction_id"] is None
    assert after["active_question"] is None


def test_v60_migration_clears_orphaned_purpose_questions_and_keeps_live_ones(saver):
    live_tx_id = saver.expense(35_000, "makan")
    live_event_id = _insert_purpose_event(saver, live_tx_id)
    orphan_event_id = _insert_purpose_event(saver, None)

    migration_sql = (
        Path(__file__).resolve().parents[2]
        / "db"
        / "migrations"
        / "V60__clear_orphaned_purpose_questions.sql"
    ).read_text(encoding="utf-8")
    saver.db(migration_sql)

    assert _active_question(saver, orphan_event_id)["active_question"] is None
    assert _active_question(saver, live_event_id)["active_question"] is not None
