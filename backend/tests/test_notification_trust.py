"""What notification wording proves: security reminders, one-time codes, conflicts, failures and refunds.

All texts, merchants, codes and amounts are synthetic (fix-notification-trust).
"""
from datetime import datetime, timezone

import pytest

from app.services.notification_evidence import collect_facts
from app.services.notification_parser import parse_notification
from test_notification_processing_database import (  # noqa: F401 - fixtures
    count_transactions, enable_ai, ingest, notification, notification_owner,
)

BCA = "com.bca.mybca.omni.android"
GOPAY = "com.gojek.gopay"
JAGO = "com.jago.digitalbanking"
SETTLED = "Pembayaran Rp45.000 ke Kedai Contoh berhasil."


def facts(text, package=GOPAY, title=None, **extra):
    return collect_facts({
        "package_name": package, "title": title, "body_text": text,
        "post_time": datetime(2026, 12, 20, 5, 40, tzinfo=timezone.utc), **extra,
    })


def assert_ignored(result, reason="hard_noise"):
    assert (result.status, result.ignore_reason, result.needs_reading) == ("ignored", reason, False)


# Security reminders and one-time codes

@pytest.mark.parametrize("reminder", [
    "Jangan berikan PIN/OTP ke siapa pun",
    "Jangan berikan PIN/OTP ke siapa pun, termasuk pihak GoPay.",
    "Mohon tidak membagikan kode OTP kepada siapa pun.",
    "Kami tidak pernah meminta OTP atau PIN kamu.",
    "Never share your PIN or OTP with anyone.",
    "Don't share your verification code with anyone!",
    "Jaga kerahasiaan PIN dan OTP kamu.",
    "PIN dan OTP bersifat rahasia.",
    "Jangan berikan PIN, OTP, atau password kepada siapa pun.",
    "Do not share your PIN, password or OTP with anyone.",
    "Kode OTP dan PIN jangan diberikan ke siapa pun.",
])
def test_security_reminder_does_not_hide_a_settled_payment(reminder):
    result = facts(f"{SETTLED} {reminder}")
    assert (result.status, result.error_code, result.needs_reading) == ("candidate", None, False)
    assert (result.direction, result.amount) == ("expense", 45_000)
    assert reminder in result.text


def test_reminder_first_keeps_the_settlement_that_follows():
    result = facts(f"Jangan berikan PIN/OTP ke siapa pun. {SETTLED}")
    assert (result.status, result.direction, result.needs_reading) == ("candidate", "expense", False)


@pytest.mark.parametrize("reference", [
    "Ref: 12345678.", "No. referensi 123456.", "Hubungi 1500746 untuk bantuan.", "20 Des 2026.",
])
def test_reference_number_beside_a_reminder_is_not_a_code(reference):
    result = facts(f"{SETTLED} {reference} Jangan berikan PIN/OTP ke siapa pun")
    assert (result.status, result.needs_reading, result.amount) == ("candidate", False, 45_000)


CODES = [
    "Kode OTP 123456 untuk transaksi Rp50.000. Jangan berikan ke siapa pun",
    "Kode OTP 123456 untuk pembayaran Rp50.000 berhasil dikirim. Jangan berikan OTP ke siapa pun",
    "Jangan berikan OTP 123456 ke siapa pun. Transaksi Rp50.000",
    "Gunakan 123456 untuk transaksi Rp50.000. Jangan berikan OTP ini ke siapa pun",
    "123456 untuk pembayaran Rp50.000 ke Kedai Contoh. Jangan bagikan PIN/OTP ke siapa pun",
    "123 456 untuk pembayaran Rp50.000 ke Kedai Contoh. Jangan bagikan kode ini ke siapa pun",
    "Your verification code is 123456 for a payment of Rp50.000. Never share this code.",
    "123456 is your code for a payment of Rp50.000 at Kedai Contoh.",
    "Kode OTP kamu 123456, jangan diberikan ke siapa pun. Transaksi Rp50.000 berhasil",
    "Your one-time password for Rp50.000 is A1B2C3. Do not share it.",
]


@pytest.mark.parametrize("text", CODES)
def test_message_that_delivers_a_code_is_ignored(text):
    assert_ignored(facts(text, package=BCA))


@pytest.mark.parametrize("ai", [False, True])
def test_code_is_never_stored(client, notification_owner, monkeypatch, ai):
    from app.db.pool import db_conn

    if ai:
        enable_ai(monkeypatch)
    results = ingest(client, *(notification(text, BCA, seconds=index) for index, text in enumerate(CODES)))["results"]
    assert {result["status"] for result in results} == {"ignored"}
    with db_conn() as conn:
        stored = conn.execute("SELECT COUNT(*) AS count FROM notification_events WHERE user_id = %s",
                              (notification_owner["user_id"],)).fetchone()["count"]
    assert stored == 0


# Noise wording against a proven settlement

CONFLICTS = [
    ("Pembayaran Rp45.000 ke Apotek Pending Sari berhasil", GOPAY),
    ("Pembayaran Rp45.000 ke Kopi Gagal Paham berhasil", GOPAY),
    ("You've paid Rp45.000 to Failed Records using your Kantong Utama Pocket.", JAGO),
    ("Rp45.000 terdebit untuk Toko Tertunda", BCA),
    ("Kamu baru aja bayar Rp45.000 ke Apotek Pending Sari pake GoPay", GOPAY),
    ("Pembayaran pesanan Rp45.000 di Apotek Pending Sari berhasil", GOPAY),
]


@pytest.mark.parametrize(("text", "package"), CONFLICTS)
def test_noise_word_in_a_settled_text_is_read_instead_of_discarded(text, package):
    result = facts(text, package=package)
    assert (result.status, result.error_code, result.needs_reading) == ("candidate", None, True)
    assert result.amount == 45_000


def test_conflict_waits_for_review_without_the_model(client, notification_owner):
    result = ingest(client, notification(CONFLICTS[0][0], GOPAY))["results"][0]
    assert (result["status"], result["error_code"]) == ("needs_review", "settlement_unproven")
    assert count_transactions(notification_owner) == 0


def test_conflict_is_queued_for_the_model(client, notification_owner, monkeypatch):
    enable_ai(monkeypatch)
    result = ingest(client, notification(CONFLICTS[0][0], GOPAY))["results"][0]
    assert result["status"] == "queued"
    assert count_transactions(notification_owner) == 0


def test_conflicting_bibit_alert_keeps_its_own_hold():
    result = facts("Pembelian Rp100.000 berhasil, transaksi lain pending", package="com.bibit.bibitid")
    assert (result.status, result.error_code) == ("needs_review", "bibit_topup_review_required")


@pytest.mark.parametrize("text", [
    "Pembayaran Rp45.000 ke Kedai Contoh gagal",
    "Pengisian saldo Rp100.000 gagal",
    "Top up request of Rp100.000 is pending",
    "Pembayaran Rp45.000 sedang diproses. Kami kabari jika berhasil",
    "Pembayaran Rp45.000 pending until completed",
    "Pesanan berhasil dibuat. Menunggu pembayaran Rp45.000",
    "Order received. Your payment of Rp45.000 is pending",
    "Rp45.000 akan dikirim ke Kedai Contoh",
    "Kedai Contoh is requesting Rp45.000 to be paid. Please confirm or reject",
    "Rp45.000 gagal dikirim ke Kedai Contoh",
])
def test_plainly_unsettled_text_stays_ignored(text):
    assert_ignored(facts(text))


# Negated success

NEGATED = [
    "Pembayaran Rp45.000 ke Kedai Contoh tidak berhasil",
    "Pembayaran Rp45.000 ke Kedai Contoh belum berhasil",
    "Pembayaran Rp45.000 ke Kedai Contoh gak berhasil",
    "Pembayaran sebesar Rp45.000 ke Kedai Contoh tidak dapat berhasil",
    "Pembayaran sebesar Rp45.000 ke Kedai Contoh tidak berhasil",
    "Transfer QRIS Rp 45.000 ke Kedai Contoh tidak berhasil",
    "Payment of Rp45.000 to Kedai Contoh was not successful.",
    "Payment of Rp45.000 to Kedai Contoh wasn't successful.",
    "Payment of Rp45.000 to Kedai Contoh was unsuccessful.",
    "Payment of Rp45.000 to Kedai Contoh has not been completed successfully.",
    "Payment of Rp45.000 to Kedai Contoh using Subscriptions Pocket was not successful.",
    "Your Top up request of Rp45.000 is unsuccessful",
    "Pembayaran sebesar Rp45.000 ke Kedai Contoh gagal",
]


@pytest.mark.parametrize("package", [GOPAY, JAGO, "com.shopeepay.id", BCA])
@pytest.mark.parametrize("text", NEGATED)
def test_negated_success_is_a_failure_on_both_layers(text, package):
    parsed = parse_notification(package, None, text, None)
    assert (parsed.is_financial, parsed.event_class, parsed.direction) == (False, "noise", None)
    assert_ignored(facts(text, package=package))


def test_negated_transfer_confirmation_is_not_a_transfer():
    assert not parse_notification(GOPAY, None, "Kamu tidak berhasil transfer ke Raka Contoh", None).is_financial


def test_failure_in_the_title_is_read_with_the_body():
    text = "Pembayaran sebesar Rp45.000 ke Kedai Contoh"
    assert not parse_notification(JAGO, "Pembayaran tidak berhasil", text, None).is_financial
    assert_ignored(facts(text, package=JAGO, title="Pembayaran tidak berhasil"))


@pytest.mark.parametrize("separate_failure", [
    "Cashback belum berhasil ditambahkan.",
    "Penukaran poin tidak berhasil.",
    "Your reward was not successful.",
])
def test_settled_payment_beside_a_separate_failure_is_held_not_dropped(separate_failure):
    result = facts(f"{SETTLED} {separate_failure}")
    assert (result.status, result.ignore_reason, result.needs_reading) == ("candidate", None, True)
    assert result.amount == 45_000


def test_condition_about_failure_does_not_undo_a_settled_payment():
    result = facts(f"{SETTLED} Jika transaksi tidak berhasil, hubungi kami.")
    assert (result.status, result.error_code, result.direction) == ("candidate", None, "expense")


@pytest.mark.parametrize("text", [
    "Transfer Rp50.000 ke Raka Contoh belum terkirim",
    "Rp50.000 tidak terdebit untuk Kedai Contoh",
    "You have not received Rp50.000 from Raka Contoh",
])
def test_negated_settlement_verb_never_proves_settlement(text):
    result = facts(text)
    assert result.status == "ignored" or result.needs_reading


def test_negated_success_is_not_stored(client, notification_owner):
    results = ingest(client, *(notification(text, GOPAY, seconds=index) for index, text in enumerate(NEGATED)))["results"]
    assert {result["status"] for result in results} == {"ignored"}
    assert count_transactions(notification_owner) == 0


# Refunds

@pytest.mark.parametrize("text", [
    "Pengembalian dana Rp42.500 berhasil karena pesanan gagal",
    "Pengembalian dana Rp42.500 karena pesanan gagal berhasil",
    "Pesanan gagal. Pengembalian dana Rp42.500 berhasil",
    "Pengembalian dana Rp42.500 berhasil karena pembayaran tidak berhasil",
    "Pembayaran Rp42.500 tidak berhasil. Dana telah dikembalikan",
    "Your transfer of Rp42.500 to Raka Contoh failed. The money has been refunded",
    "Refund of Rp42.500 was successful because your order failed",
    "Refund of Rp42.500 for your failed order was successful",
    "Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan",
])
def test_settled_refund_stays_settled_when_it_names_the_failed_order(text):
    result = facts(text)
    assert (result.status, result.error_code, result.needs_reading) == ("candidate", None, False)
    assert (result.direction, result.amount) == ("income", 42_500)


def test_parser_reads_a_refund_that_names_the_failed_order():
    parsed = parse_notification(GOPAY, None, "Pengembalian dana Rp42.500 berhasil karena pesanan gagal", None)
    assert (parsed.direction, parsed.amount, parsed.category_hint) == ("in", 42_500, "Refund")


@pytest.mark.parametrize("text", [
    "Pengembalian dana Rp42.500 karena pesanan gagal sedang diproses",
    "Pesanan gagal. Pengembalian dana Rp42.500 sedang diproses",
    "Pengembalian dana Rp42.500 tidak berhasil",
    "Pengembalian dana Rp42.500 untuk pembayaran ke Kedai Contoh gagal",
    "Refund of Rp42.500 was not successful",
])
def test_unsettled_refund_stays_ignored(text):
    assert not parse_notification(GOPAY, None, text, None).is_financial
    assert_ignored(facts(text))


@pytest.mark.parametrize("text", [
    "Pengembalian dana Rp42.500 akan masuk ke saldo dalam 3 hari",
    "Refund of Rp42.500 will be credited in 3 days",
    "Dana Rp42.500 belum dikembalikan",
])
def test_promised_refund_is_not_settled(text):
    result = facts(text)
    assert result.direction is None and result.needs_reading
