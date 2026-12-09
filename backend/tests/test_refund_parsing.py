"""Refund notification classification and direction precedence regression tests.

All texts, merchants, and amounts are synthetic.
"""
from datetime import datetime, timezone

import pytest

from app.services.notification_evidence import collect_facts
from app.services.notification_parser import parse_notification
from test_notification_processing_database import (  # noqa: F401 - fixtures
    ingest, notification, notification_owner,
)


def _event(
    package_name: str,
    title: str | None,
    body_text: str,
    *,
    expected_direction: str | None = None,
    expected_amount: int | None = None,
) -> dict:
    return {
        "package_name": package_name,
        "title": title,
        "body_text": body_text,
        "big_text": body_text,
        "post_time": datetime(2026, 12, 9, 5, 40, 30, tzinfo=timezone.utc),
        "expected_direction": expected_direction,
        "expected_amount": expected_amount,
    }


def test_shopeepay_settled_refund_quoting_payment_parses_as_income():
    title = "Pengembalian dana sebesar Rp42.500 berhasil"
    body = "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."

    parsed = parse_notification("com.shopeepay.id", title, body, body)
    assert parsed.is_financial is True
    assert parsed.event_class == "income"
    assert parsed.direction == "in"
    assert parsed.amount == 42500
    assert parsed.counterparty == "Cloud Services"
    assert parsed.category_hint == "Refund"

    facts = collect_facts(_event("com.shopeepay.id", title, body))
    assert facts.status == "candidate"
    assert facts.error_code is None
    assert facts.direction == "income"
    assert facts.amount == 42500
    assert facts.needs_reading is False


def test_shopee_main_app_settled_refund_also_resolves_as_income():
    title = "Pengembalian dana sebesar Rp42.500 berhasil"
    body = "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."

    facts = collect_facts(_event("com.shopee.id", title, body, expected_direction="in", expected_amount=42500))
    assert facts.status == "candidate"
    assert facts.error_code is None
    assert facts.direction == "income"
    assert facts.amount == 42500


def test_english_payment_refund_resolves_as_income_ahead_of_jago_payment_regex():
    body = "Your payment of Rp75.000 to Studio Awan has been refunded."

    parsed = parse_notification("com.jago.digitalbanking", "Refund", body, body)
    assert parsed.is_financial is True
    assert parsed.event_class == "income"
    assert parsed.direction == "in"
    assert parsed.amount == 75000
    assert parsed.counterparty == "Studio Awan"
    assert parsed.category_hint == "Refund"

    facts = collect_facts(_event("com.jago.digitalbanking", "Refund", body))
    assert facts.status == "candidate"
    assert facts.error_code is None
    assert facts.direction == "income"
    assert facts.amount == 75000
    assert facts.needs_reading is False


def test_english_refund_without_structured_payment_clause_resolves_via_fallback():
    body = "Rp60.000 has been refunded to your account."
    facts = collect_facts(_event("com.jago.digitalbanking", "Refund", body))
    assert facts.status == "candidate"
    assert facts.error_code is None
    assert facts.direction == "income"
    assert facts.amount == 60000
    assert facts.needs_reading is False


@pytest.mark.parametrize(
    "body",
    [
        "Pengembalian dana sebesar Rp42.500 sedang diproses.",
        "Pengembalian dana sebesar Rp42.500 gagal.",
        "Refund of Rp42.500 failed.",
        "Refund of Rp42.500 is pending.",
    ],
)
def test_pending_or_failed_refund_notices_are_ignored(body):
    parsed = parse_notification("com.shopeepay.id", "Pengembalian dana", body, body)
    assert parsed.is_financial is False

    facts = collect_facts(_event("com.shopeepay.id", "Pengembalian dana", body))
    assert facts.status == "ignored"
    assert facts.ignore_reason == "hard_noise"


def test_submitted_refund_request_with_berhasil_is_never_classified_as_settled_transaction():
    body = "Permintaan pengembalian dana Rp42.500 untuk pembayaran ke Cloud Services berhasil diajukan."

    parsed = parse_notification("com.shopeepay.id", "Pengembalian dana", body, body)
    assert parsed.is_financial is False

    facts = collect_facts(_event("com.shopeepay.id", "Pengembalian dana", body))
    assert facts.direction is None
    assert facts.needs_reading is True


def test_legacy_companion_outbound_hint_triggers_conflict_instead_of_booking_expense():
    title = "Pengembalian dana sebesar Rp42.500 berhasil"
    body = "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."

    facts = collect_facts(
        _event("com.shopeepay.id", title, body, expected_direction="out", expected_amount=42500)
    )
    assert facts.status == "needs_review"
    assert facts.error_code == "conflicting_mobile_direction"
    assert facts.direction == "income"


def test_ordinary_jago_and_debit_payments_stay_expenses():
    jago = parse_notification("com.jago.digitalbanking", "Payment", "Pembayaran sebesar Rp35.000 ke Kedai Awan berhasil")
    assert jago.is_financial is True
    assert jago.direction == "out"
    assert jago.event_class == "expense"

    debit = parse_notification("com.bca.mybca.omni.android", "Debit", "Rp25.000 terdebit untuk Kedai Awan")
    assert debit.is_financial is True
    assert debit.direction == "out"


def test_shopeepay_refund_ingests_as_income_and_credits_balance(client, notification_owner):
    from app.db.pool import db_conn

    owner = notification_owner
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, name, type, initial_balance) VALUES (gen_random_uuid(), %s, 'ShopeePay', 'ewallet', 100000)",
            (owner["user_id"],),
        )
        conn.commit()

    payload = {
        **notification(
            "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan.",
            "com.shopeepay.id",
        ),
        "title": "Pengembalian dana sebesar Rp42.500 berhasil",
        "expected_amount": 42500,
        "expected_direction": "in",
    }
    result = ingest(client, payload)["results"][0]
    assert result["status"] == "recorded", result

    with db_conn() as conn:
        tx = conn.execute(
            "SELECT type, amount, merchant FROM transactions WHERE user_id = %s AND id = %s",
            (owner["user_id"], result["transaction_id"]),
        ).fetchone()
    assert tx is not None
    assert tx["type"] == "income"
    assert int(tx["amount"]) == 42500
    assert tx["merchant"] == "Cloud Services"


def test_shopeepay_refund_with_legacy_out_hint_parks_for_review(client, notification_owner):
    from app.db.pool import db_conn

    owner = notification_owner
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, name, type, initial_balance) VALUES (gen_random_uuid(), %s, 'ShopeePay', 'ewallet', 100000)",
            (owner["user_id"],),
        )
        conn.commit()

    payload = {
        **notification(
            "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan.",
            "com.shopeepay.id",
        ),
        "title": "Pengembalian dana sebesar Rp42.500 berhasil",
        "expected_amount": 42500,
        "expected_direction": "out",
    }
    result = ingest(client, payload)["results"][0]
    assert result["status"] == "needs_review", result
    assert result.get("transaction_id") is None
