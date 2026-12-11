"""Regression tests for Batch 1A: source-pocket quick options, safe Bibit capture, and capture verbs.

All names, accounts, and amounts are synthetic.
"""

from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.services.capture_parsing import parse_capture
from app.services.notification_evidence import collect_facts
from test_notification_processing_database import count_transactions, ingest, notification, notification_owner  # noqa: F401
from test_notification_source_pocket import answer, complete, respond, transfer
from test_text_capture import answered, captured, owner  # noqa: F401


def test_source_pocket_quick_options_prioritize_suggested_and_reject_archived(client, notification_owner):
    from app.db.pool import db_conn

    owner = notification_owner
    third = str(uuid4())
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, parent_id, name, type) VALUES (%s, %s, %s, 'Belanja', 'bank')",
            (third, owner["user_id"], owner["jago"]),
        )
        conn.execute(
            "INSERT INTO categories (user_id, name, kind) VALUES (%s, 'Transfer Keluar', 'expense')",
            (owner["user_id"],),
        )
        conn.commit()

    [result] = ingest(client, transfer(version="2.4.9"))["results"]
    if result["status"] == "queued":
        result = complete(client, result)
    assert result["status"] == "needs_confirmation"
    confirmation = result["confirmation"]
    assert confirmation["type"] == "source_pocket"
    quick = confirmation["quick_options"]
    assert 1 <= len(quick) <= 2
    assert quick[0]["id"] == confirmation["suggested_account_id"]
    assert all(item["id"] and item["label"] for item in quick)

    full = client.get(f"/api/ingest/notifications/{result['event_id']}/source-pockets").json()["result"]["options"]
    assert len(full) == 3

    chosen_id = quick[0]["id"]
    with db_conn() as conn:
        conn.execute("UPDATE accounts SET is_archived = TRUE WHERE user_id = %s AND id = %s", (owner["user_id"], chosen_id))
        conn.commit()
    rejected = respond(client, result, answer(result, chosen_id))
    assert rejected.status_code == 409
    assert count_transactions(owner) == 0


def test_bibit_settled_notification_routes_to_review_without_expense(client, notification_owner):
    owner = notification_owner
    payload = {
        **notification(
            "Pembelian Reksa Dana Pasar Uang Rp500.000 berhasil",
            "com.bibit.bibitid",
            seconds=10,
        ),
        "title": "Transaksi Bibit Berhasil",
    }
    [result] = ingest(client, payload)["results"]
    if result["status"] == "queued":
        result = complete(client, result)
    assert result["status"] == "needs_review"
    assert result["error_code"] == "bibit_topup_review_required"
    assert count_transactions(owner) == 0


@pytest.mark.parametrize("text", [
    "Promo cashback reksa dana hingga Rp50.000",
    "NAV pasar uang naik 2% bulan ini",
    "Pembelian Reksa Dana Pasar Uang Rp500.000 sedang diproses",
])
def test_bibit_promo_and_unsettled_alerts_are_ignored(client, notification_owner, text):
    owner = notification_owner
    payload = notification(text, "com.bibit.bibitid", seconds=15)
    facts = collect_facts({**payload, "post_time": datetime.fromisoformat(payload["post_time"])})
    assert facts.status == "ignored"
    [result] = ingest(client, payload)["results"]
    if result["status"] == "queued":
        result = complete(client, result)
    assert result["status"] == "ignored"
    assert count_transactions(owner) == 0


def test_text_capture_shorthand_transfer_verbs_record_bilateral_movement(client, owner):
    from app.db.pool import db_conn

    gopay_pocket = str(uuid4())
    tabungan_pocket = str(uuid4())
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, parent_id, name, type, initial_balance) VALUES (%s, %s, %s, 'Gopay', 'bank', 500000)",
            (gopay_pocket, owner["user_id"], owner["jago"]),
        )
        conn.execute(
            "INSERT INTO accounts (id, user_id, parent_id, name, type, initial_balance) VALUES (%s, %s, %s, 'Tabungan', 'bank', 100000)",
            (tabungan_pocket, owner["user_id"], owner["jago"]),
        )
        conn.commit()

    first = captured(client, "tf 150rb dari jago gopay ke tabungan")
    assert first["status"] == "recorded"
    assert first["movement"]["source"]["account_id"] == gopay_pocket
    assert first["movement"]["target"]["account_id"] == tabungan_pocket
    assert first["movement"]["source"]["amount"] == 150000

    second = captured(client, "geser 50rb dari tabungan ke jago gopay")
    assert second["status"] == "recorded"
    assert second["movement"]["source"]["account_id"] == tabungan_pocket
    assert second["movement"]["target"]["account_id"] == gopay_pocket
    assert second["movement"]["source"]["amount"] == 50000


def test_text_capture_external_transfer_and_transfer_masuk_preserve_non_movement_kinds():
    now = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)
    accounts = [
        {"id": "bca-1", "name": "BCA", "type": "bank", "parent_id": None, "default_pocket_id": None},
        {"id": "spay-1", "name": "SPayLater", "type": "credit", "parent_id": None, "default_pocket_id": None},
    ]

    external = parse_capture("transfer 100rb ke Budi dari BCA", now, accounts=accounts, aliases=[], tz="Asia/Jakarta")
    assert external.kind == "expense"
    assert external.movement_form is None

    inbound = parse_capture("transfer masuk 500rb ke BCA", now, accounts=accounts, aliases=[], tz="Asia/Jakarta")
    assert inbound.kind == "income"
    assert inbound.movement_form is None

    credit_buy = parse_capture("bayar kopi 25rb pakai spaylater", now, accounts=accounts, aliases=[], tz="Asia/Jakarta")
    assert credit_buy.kind == "expense"
    assert credit_buy.movement_form is None


def test_text_capture_credit_bill_payment_records_liquid_to_credit_movement(client, owner):
    from app.db.pool import db_conn

    spaylater = str(uuid4())
    shopeepay = str(uuid4())
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, name, type, initial_balance, credit_limit) VALUES (%s, %s, 'SPayLater', 'credit', -5000000, 10000000)",
            (spaylater, owner["user_id"]),
        )
        conn.execute(
            "INSERT INTO accounts (id, user_id, name, type, initial_balance) VALUES (%s, %s, 'ShopeePay', 'ewallet', 6000000)",
            (shopeepay, owner["user_id"]),
        )
        conn.commit()

    recorded = captured(client, "bayar spaylater 4,4jt dari shopeepay")
    assert recorded["status"] == "recorded"
    assert recorded["movement"] is not None
    assert recorded["movement"]["source"]["account_id"] == shopeepay
    assert recorded["movement"]["target"]["account_id"] == spaylater
    assert recorded["movement"]["source"]["amount"] == 4400000


def test_text_capture_credit_bill_without_source_asks_liquid_only_accounts(client, owner):
    from app.db.pool import db_conn

    spaylater = str(uuid4())
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO accounts (id, user_id, name, type, initial_balance, credit_limit) VALUES (%s, %s, 'SPayLater', 'credit', -1000000, 5000000)",
            (spaylater, owner["user_id"]),
        )
        conn.commit()

    asked = captured(client, "bayar tagihan spaylater 500rb")
    assert asked["status"] == "needs_detail"
    assert asked["question"]["type"] == "account"
    assert asked["question"]["role"] == "source"
    option_ids = {opt["id"] for opt in asked["question"]["options"]}
    assert spaylater not in option_ids
    assert all(opt["type"] != "credit" for opt in asked["question"]["options"])

    # Submitting the credit account as source is rejected cleanly.
    bad = client.post(
        f"/api/capture/{asked['id']}/answer",
        json={"question_id": asked["question"]["question_id"], "reply_id": str(uuid4()), "account_id": spaylater},
    )
    assert bad.status_code == 422

    # Answering with a liquid account completes the liquid -> credit movement.
    finished = answered(client, asked, account_id=owner["cash"])
    assert finished["status"] == "recorded"
    assert finished["movement"]["source"]["account_id"] == owner["cash"]
    assert finished["movement"]["target"]["account_id"] == spaylater
    assert finished["movement"]["source"]["amount"] == 500000
