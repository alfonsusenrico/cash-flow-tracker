"""Shared bills: people, photos, reading, messages, repayments and what they leave untouched.

People, numbers and bills are made up. The model is mocked.
"""
import asyncio
import io
import logging
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import psycopg
import pytest
from PIL import Image

from app.services.bill_reading import BillReading
from app.services.openai_notification_provider import ProviderError
from signed_in import leaked, signed_in
from test_notification_processing_database import notification_owner  # noqa: F401 - fixture
from test_text_capture import query


@pytest.fixture
def owner(notification_owner, monkeypatch, tmp_path):
    from app.db.pool import db_conn
    from app.main import app
    from app.services import receipts, split_bill_photos
    from app.services.auth import get_session_user

    stored = replace(receipts.settings, receipts_dir=str(tmp_path))
    monkeypatch.setattr(receipts, "settings", stored)
    monkeypatch.setattr(split_bill_photos, "settings", stored)
    ids = {**notification_owner, "offset": str(uuid4()), "food": str(uuid4()), "files": tmp_path}
    with db_conn() as conn:
        conn.execute("INSERT INTO categories (id, user_id, name, kind, offsets_spending) VALUES (%s, %s, 'Patungan', 'income', TRUE)",
                     (ids["offset"], ids["user_id"]))
        conn.execute("INSERT INTO categories (id, user_id, name, kind, kakeibo_type) VALUES (%s, %s, 'Makan', 'expense', 'want')",
                     (ids["food"], ids["user_id"]))
        conn.commit()
    app.dependency_overrides[get_session_user] = signed_in({"id": ids["user_id"], "currency": "IDR"})
    return ids


@pytest.fixture
def stranger(owner):
    from app.db.pool import db_conn

    user_id = str(uuid4())
    with db_conn() as conn:
        conn.execute("INSERT INTO users (id, username, name, password_hash, invite_code) VALUES (%s, %s, 'Lain', 'synthetic', 'TEST')",
                     (user_id, f"split_{uuid4().hex}"))
        conn.commit()
    yield user_id
    with db_conn() as conn:
        conn.execute("DELETE FROM users WHERE id = %s", (user_id,))
        conn.commit()


def ok(response):
    assert response.status_code == 200, response.text
    return response.json()


def refused(response, status, code):
    assert (response.status_code, response.json()["detail"]["code"]) == (status, code), response.text


def me(client):
    return ok(client.get("/api/split-people"))["people"][0]


def person(client, name, phone=None, payments=()):
    return ok(client.post("/api/split-people", json={"name": name, "phone": phone, "payments": list(payments)}))["person"]


def new_bill(client):
    return ok(client.post("/api/split-bills"))["bill"]


def body(bill, **changes):
    return {
        "version": bill["version"], "title": bill["title"], "bill_date": bill["bill_date"],
        "total": bill["printed_total"], "payer_person_id": bill["payer_person_id"], "payments": bill["payments"],
        "expense_id": bill["expense"]["id"] if bill["expense"] else None,
        "message_language": bill["message_language"], "member_ids": [row["person_id"] for row in bill["members"]],
        "lines": bill["lines"], "charges": bill["charges"], **changes,
    }


def save(client, bill, **changes):
    return ok(client.put(f"/api/split-bills/{bill['id']}", json=body(bill, **changes)))["bill"]


def line(name, amount, *people, quantity=1):
    return {"name": name, "quantity": quantity, "amount": amount,
            "shares": [{"person_id": row["id"], "weight": 1} for row in people]}


TAX = {"kind": "tax", "label": "PB1", "amount": 11_000, "spread": "ordered", "included": False}
WALLET = {"provider": "DANA", "number": "081200000009", "holder": "Raka"}


def dinner(client, payer=None, **changes):
    """Rp 111.000: the owner owes 66.600 and Beni 44.400."""
    owner_row, beni = me(client), person(client, "Beni", "0812-0000-0001")
    bill = save(client, new_bill(client), title="Kedai Awan", total=111_000,
                member_ids=[owner_row["id"], beni["id"]], payer_person_id=(payer or owner_row)["id"],
                lines=[line("Ayam", 60_000, owner_row), line("Mie", 40_000, beni)], charges=[TAX], **changes)
    return bill, owner_row, beni


def shares(bill):
    return {row["name"]: row["share"] for row in bill["members"]}


def ledger(owner):
    return query("SELECT * FROM transactions WHERE user_id = %s ORDER BY id", (owner["user_id"],))


def transaction(owner, kind, amount, name, *, category, when=None):
    row_id = str(uuid4())
    from app.db.pool import db_conn
    with db_conn() as conn:
        conn.execute(
            """INSERT INTO transactions (id, user_id, account_id, category_id, type, amount, name, date)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s)""",
            (row_id, owner["user_id"], owner["bca"], owner[category], kind, amount, name, when or datetime.now(timezone.utc)))
        conn.commit()
    return row_id


# --- People and bills ----------------------------------------------------------------------------


def test_a_new_bill_already_has_the_owner_as_payer_and_first_person(client, owner):
    bill = new_bill(client)
    assert (bill["payer_is_self"], [row["is_self"] for row in bill["members"]]) == (True, [True])
    assert bill["problems"] == ["no_lines"]


def test_an_equal_split_needs_no_item_assignment(client, owner):
    owner_row, beni = me(client), person(client, "Beni")
    bill = save(client, new_bill(client), member_ids=[owner_row["id"], beni["id"]], lines=[line("Makan", 100_001)])
    assert bill["ready"] is True
    assert shares(bill) == {"Raka Purnama": 50_001, "Beni": 50_000}


def test_items_and_tax_are_split(client, owner):
    bill, _, _ = dinner(client)
    assert shares(bill) == {"Raka Purnama": 66_600, "Beni": 44_400}
    listed = ok(client.get("/api/split-bills"))["bills"][0]
    assert listed["progress"] == {"people": 1, "paid": 0, "remaining": 44_400}


@pytest.mark.parametrize("typed,stored", [
    ("0812-0000-0001", "6281200000001"), ("+62 812 0000 0001", "6281200000001"), ("81200000001", "6281200000001"),
    ("006281200000001", "6281200000001"), ("+65 8000 0001", "6580000001"), ("", None),
])
def test_numbers_are_stored_for_a_chat_link(client, owner, typed, stored):
    assert person(client, "Beni", typed)["phone"] == stored


@pytest.mark.parametrize("typed", ["0812", "abc", "+0812345678", "08120000000100000"])
def test_an_impossible_number_is_refused(client, owner, typed):
    refused(client.post("/api/split-people", json={"name": "Beni", "phone": typed}), 422, "split_person_phone_invalid")


def test_the_last_group_is_offered_again(client, owner):
    _, owner_row, beni = dinner(client)
    new_bill(client)
    assert ok(client.get("/api/split-people"))["recent"] == [owner_row["id"], beni["id"]]


def test_an_outdated_copy_changes_nothing(client, owner):
    bill, _, _ = dinner(client)
    save(client, bill, title="Baru")
    refused(client.put(f"/api/split-bills/{bill['id']}", json=body(bill, title="Lama")), 409, "split_bill_changed")
    assert ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]["title"] == "Baru"


def test_an_old_bill_keeps_its_names_and_accounts(client, owner):
    friend = person(client, "Beni", payments=[WALLET])
    bill = save(client, new_bill(client), member_ids=[me(client)["id"]], payer_person_id=friend["id"],
                payments=friend["payments"], lines=[line("Makan", 50_000)])
    ok(client.put(f"/api/split-people/{friend['id']}", json={"name": "Benny", "payments": [{**WALLET, "number": "0899"}]}))
    kept = ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]
    assert (kept["payer_name"], kept["payments"][0]["number"]) == ("Beni", WALLET["number"])
    assert save(client, kept)["payer_name"] == "Benny"


def test_removing_a_person_in_use_keeps_the_bill_and_erases_their_number(client, owner):
    bill, _, beni = dinner(client)
    ok(client.delete(f"/api/split-people/{beni['id']}"))
    assert [row["name"] for row in ok(client.get("/api/split-people"))["people"]] == ["Raka Purnama"]
    assert query("SELECT phone, payments FROM split_people WHERE id = %s", (beni["id"],)) == [{"phone": None, "payments": []}]
    kept = ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]
    assert shares(save(client, kept, title="Tetap"))["Beni"] == 44_400
    refused(client.put(f"/api/split-bills/{new_bill(client)['id']}", json=body(new_bill(client), member_ids=[beni["id"]])),
            422, "split_bill_invalid")
    refused(client.delete(f"/api/split-people/{me(client)['id']}"), 409, "split_person_self")


@pytest.mark.parametrize("changes", [
    {"charges": [{**TAX, "amount": -1}]}, {"charges": [{**TAX, "kind": "discount"}]},
    {"lines": [{**line("Mie", 1_000), "shares": [{"person_id": str(uuid4()), "weight": 1}]}]},
    {"lines": [line("\u200b \n", 1_000)]}, {"expense_id": str(uuid4())}, {"member_ids": [str(uuid4())]},
])
def test_invalid_content_is_refused(client, owner, changes):
    refused(client.put(f"/api/split-bills/{(bill := new_bill(client))['id']}", json=body(bill, **changes)), 422, "split_bill_invalid")


def test_bills_photos_and_people_of_another_account_are_not_found(client, owner, stranger):
    from app.main import app
    from app.services.auth import get_session_user

    bill, _, beni = dinner(client)
    photo = ok(upload(client, bill, jpeg()))["photo"]["id"]
    app.dependency_overrides[get_session_user] = signed_in({"id": stranger, "currency": "IDR"})
    base = f"/api/split-bills/{bill['id']}"
    for call in (
        client.get(base), client.put(base, json=body(bill)), client.delete(base), client.get(f"{base}/photos/{photo}"),
        client.delete(f"{base}/photos/{photo}"), upload(client, bill, jpeg()), client.get(f"{base}/messages"),
        client.get(f"{base}/repayments"), client.post(f"{base}/members/{beni['id']}/opened"),
        client.post(f"{base}/members/{beni['id']}/paid", json={}), client.delete(f"{base}/members/{beni['id']}/paid"),
        client.put(f"/api/split-people/{beni['id']}", json={"name": "X"}), client.delete(f"/api/split-people/{beni['id']}"),
    ):
        assert call.status_code == 404, call.request.url
    own = new_bill(client)
    refused(client.put(f"/api/split-bills/{own['id']}", json=body(own, member_ids=[beni["id"]])), 422, "split_bill_invalid")
    assert ok(client.get("/api/split-bills"))["bills"][0]["id"] == own["id"]


def test_the_database_refuses_another_accounts_rows(client, owner, stranger):
    from app.db.pool import db_conn

    bill, _, beni = dinner(client)
    for statement, params in [
        ("INSERT INTO split_bills (user_id, bill_date, message_language, payer_person_id) VALUES (%s, NOW(), 'id', %s)", (stranger, beni["id"])),
        ("INSERT INTO split_bill_members (user_id, bill_id, person_id, position, name) VALUES (%s, %s, %s, 9, 'X')", (stranger, bill["id"], person(client, "Ayu")["id"])),
        ("INSERT INTO split_bills (user_id, bill_date, message_language, expense_id) VALUES (%s, NOW(), 'id', %s)",
         (stranger, transaction(owner, "expense", 1_000, "Makan", category="food"))),
    ]:
        with db_conn() as conn, pytest.raises(psycopg.errors.ForeignKeyViolation):
            conn.execute(statement, params)
            conn.commit()


def test_an_api_key_cannot_open_bills(client):
    refused(client.get("/api/split-bills", headers={"Authorization": "Bearer synthetic"}), 403, "session_required")


# --- Photos --------------------------------------------------------------------------------------


def jpeg(size=(60, 30), *, orientation=None, location=False):
    image, output, exif = Image.new("RGB", size, "white"), io.BytesIO(), Image.Exif()
    if orientation:
        exif[0x0112] = orientation
    if location:
        exif.get_ifd(0x8825)[1] = "S"
    image.save(output, format="JPEG", exif=exif)
    return output.getvalue()


def upload(client, bill, raw):
    return client.post(f"/api/split-bills/{bill['id']}/photos", files={"file": ("nota.jpg", raw, "image/jpeg")})


def test_a_photo_is_stored_upright_small_and_without_metadata(client, owner):
    bill = new_bill(client)
    photo = ok(upload(client, bill, jpeg((3000, 1000), orientation=6, location=True)))["photo"]["id"]
    response = client.get(f"/api/split-bills/{bill['id']}/photos/{photo}")
    stored = Image.open(io.BytesIO(response.content))
    assert (stored.format, stored.size, len(stored.getexif())) == ("WEBP", (733, 2200), 0)
    assert response.headers["cache-control"] == "private, no-store"


def test_five_photos_at_most_and_only_pictures(client, owner):
    bill = new_bill(client)
    refused(upload(client, bill, b"%PDF-1.4 not a picture"), 400, "split_bill_photo_invalid")
    for _ in range(5):
        ok(upload(client, bill, jpeg()))
    refused(upload(client, bill, jpeg()), 422, "split_bill_photo_limit")
    assert len(files(owner)) == 5


def files(owner):
    return [path for path in owner["files"].rglob("*") if path.is_file()]


def test_photos_go_after_thirty_days_and_with_their_bill(client, owner):
    from app.db.pool import db_conn
    from app.services.split_bill_photos import sweep_photos

    old, recent = new_bill(client), new_bill(client)
    ok(upload(client, old, jpeg()))
    ok(upload(client, recent, jpeg()))
    with db_conn() as conn:
        conn.execute("UPDATE split_bill_photos SET uploaded_at = NOW() - INTERVAL '31 days' WHERE bill_id = %s", (old["id"],))
        conn.commit()
    sweep_photos()
    assert ok(client.get(f"/api/split-bills/{old['id']}"))["bill"]["photos"] == []
    assert len(files(owner)) == 1
    ok(client.delete(f"/api/split-bills/{recent['id']}"))
    assert files(owner) == []


# --- Reading -------------------------------------------------------------------------------------


def reading(**changes):
    return BillReading.model_validate({
        "is_bill": True, "merchant": "Kedai Rahasia", "date": None,
        "lines": [{"name": "Ayam\nGeprek", "quantity": 2, "amount": 100_000}],
        "charges": [{"kind": "tax", "label": "PB1", "amount": 10_000, "included": False},
                    {"kind": "discount", "label": "Promo", "amount": 5_000, "included": False}],
        "total": 105_000, **changes,
    })


@pytest.fixture
def reader(owner, monkeypatch):
    from app.main import app
    from app.services import bill_reading

    monkeypatch.setattr(bill_reading, "settings", replace(
        bill_reading.settings, notification_ai_enabled=True, notification_ai_configuration_error=None,
        notification_ai_model="gpt-5.6-luna", notification_ai_reasoning_effort="low", openai_api_key="synthetic"))
    provider = SimpleNamespace(model="gpt-5.6-luna", last_usage={"input_tokens": 900, "output_tokens": 80},
                               read_bill=AsyncMock(return_value=reading()))
    monkeypatch.setattr(app.state, "bill_reader", provider, raising=False)
    return provider


def photographed(client, count=1):
    bill = new_bill(client)
    for _ in range(count):
        ok(upload(client, bill, jpeg()))
    return bill


def read(client, bill, replace_items=False):
    return client.post(f"/api/split-bills/{bill['id']}/read", json={"replace": replace_items})


def reads(owner):
    return query("SELECT outcome, input_tokens, bill_id FROM split_bill_reads WHERE user_id = %s ORDER BY started_at", (owner["user_id"],))


def test_photos_are_read_together_into_the_bill(client, owner, reader, caplog):
    caplog.set_level(logging.DEBUG)
    bill = ok(read(client, photographed(client, 2)))["bill"]
    assert len(reader.read_bill.await_args.args[0]) == 2
    assert (bill["title"], bill["printed_total"], bill["difference"], bill["ready"]) == ("Kedai Rahasia", 105_000, 0, True)
    assert bill["lines"] == [{"name": "Ayam Geprek", "quantity": 2, "amount": 100_000, "shares": []}]
    assert [(row["kind"], row["amount"], row["spread"]) for row in bill["charges"]] == [
        ("tax", 10_000, "ordered"), ("discount", -5_000, "ordered")]
    assert [(row["outcome"], row["input_tokens"]) for row in reads(owner)] == [("ok", 900)]
    assert leaked([record.getMessage() for record in caplog.records], {"Rahasia", "Geprek", "PB1"}) == []


def test_a_bill_without_printed_fees_gets_none(client, owner, reader):
    reader.read_bill.return_value = reading(charges=[], total=100_000)
    bill = ok(read(client, photographed(client)))["bill"]
    assert (bill["charges"], bill["total"], bill["ready"]) == ([], 100_000, True)


def test_an_implausible_date_is_dropped(client, owner, reader):
    reader.read_bill.return_value = reading(date="1999-01-02")
    bill = photographed(client)
    assert ok(read(client, bill))["bill"]["bill_date"] == bill["bill_date"]


def test_reading_again_asks_before_replacing(client, owner, reader):
    bill = photographed(client)
    ok(read(client, bill))
    refused(read(client, bill), 409, "split_bill_has_items")
    assert reader.read_bill.await_count == 1
    ok(read(client, bill, replace_items=True))


@pytest.mark.parametrize("error,status,code,outcome", [
    (ProviderError("provider_invalid_output"), 502, "split_bill_read_failed", "provider_invalid_output"),
    (ProviderError("provider_timeout"), 502, "split_bill_read_failed", "provider_timeout"),
    (RuntimeError("synthetic"), 500, None, "failed"),
])
def test_a_failed_read_stores_nothing(client, owner, reader, error, status, code, outcome):
    bill = photographed(client)
    reader.read_bill.side_effect = error
    if code:
        refused(read(client, bill), status, code)
    else:
        with pytest.raises(RuntimeError):
            read(client, bill)
    after = ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]
    assert (after["lines"], after["version"], len(after["photos"])) == ([], bill["version"], 1)
    assert reads(owner)[0]["outcome"] == outcome


def test_a_photo_that_is_no_bill_is_said_so(client, owner, reader):
    reader.read_bill.return_value = reading(is_bill=False, lines=[], charges=[], total=None)
    refused(read(client, photographed(client)), 422, "split_bill_not_a_bill")


def test_a_slow_read_is_given_up(client, owner, reader, monkeypatch):
    from app.services import bill_reading

    async def slow(*_, **__):
        await asyncio.sleep(5)

    monkeypatch.setattr(bill_reading, "READING_TIMEOUT", 0.05)
    reader.read_bill.side_effect = slow
    refused(read(client, photographed(client)), 502, "split_bill_read_failed")
    assert reads(owner)[0]["outcome"] == "provider_timeout"


def test_an_edit_during_the_read_wins(client, owner, reader):
    bill = photographed(client)

    async def edited(*_, **__):
        await asyncio.to_thread(save, client, bill, title="Diketik")
        return reading()

    reader.read_bill.side_effect = edited
    refused(read(client, bill), 409, "split_bill_changed")
    after = ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]
    assert (after["title"], after["lines"]) == ("Diketik", [])


def test_one_read_at_a_time_and_thirty_a_day(client, owner, reader):
    from app.db.pool import db_conn

    bill = photographed(client)

    def record(count, **values):
        with db_conn() as conn:
            conn.execute(
                """INSERT INTO split_bill_reads (user_id, bill_id, model, prompt_version, finished_at)
                   SELECT %s, %s, 'm', 'p', CASE WHEN %s THEN NOW() END FROM generate_series(1, %s)""",
                (owner["user_id"], bill["id"], values["finished"], count))
            conn.commit()

    record(1, finished=False)
    refused(read(client, bill), 409, "split_bill_reading")
    record(29, finished=True)
    with db_conn() as conn:
        conn.execute("UPDATE split_bill_reads SET finished_at = NOW() WHERE user_id = %s", (owner["user_id"],))
        conn.commit()
    refused(read(client, bill), 429, "split_bill_read_limit")
    ok(client.delete(f"/api/split-bills/{bill['id']}"))
    refused(read(client, photographed(client)), 429, "split_bill_read_limit")
    reader.read_bill.assert_not_awaited()


def test_without_photos_or_ai_the_owner_types(client, owner, reader, monkeypatch):
    from app.main import app

    refused(read(client, new_bill(client)), 422, "split_bill_no_photos")
    monkeypatch.setattr(app.state, "bill_reader", None)
    refused(read(client, photographed(client)), 503, "split_bill_ai_unavailable")
    assert ok(client.get("/api/split-bills"))["can_read_photos"] is False


# --- Messages ------------------------------------------------------------------------------------


def messages(client, bill):
    return ok(client.get(f"/api/split-bills/{bill['id']}/messages"))


def chat(link):
    parts = urlsplit(link)
    assert (parts.scheme, parts.netloc) == ("https", "wa.me")
    return parts.path, parse_qs(parts.query)["text"][0]


def test_messages_for_a_group_and_for_each_person(client, owner):
    bill, _, _ = dinner(client, payments=[WALLET], bill_date="2026-12-29")
    sent = messages(client, bill)
    assert sent["group"]["text"] == (
        "*Kedai Awan*\n29 Des 2026 · Total Rp 111.000\nDibayar oleh Raka Purnama\n\n"
        "*Raka Purnama (sudah bayar tagihan): Rp 66.600*\n- Ayam: Rp 60.000\n- Pajak dan biaya: Rp 6.600\n\n"
        "*Beni: Rp 44.400*\n- Mie: Rp 40.000\n- Pajak dan biaya: Rp 4.400\n\n"
        "Transfer ke Raka Purnama:\n- DANA 081200000009 a.n. Raka")
    assert chat(sent["group"]["link"]) == ("/", sent["group"]["text"])
    [message] = sent["people"]
    assert message["text"] == (
        "Halo Beni, ini bagian untuk *Kedai Awan* (29 Des 2026):\n\n- Mie: Rp 40.000\n- Pajak dan biaya: Rp 4.400\n"
        "*Total: Rp 44.400*\n\nTransfer ke Raka Purnama:\n- DANA 081200000009 a.n. Raka")
    assert chat(message["link"]) == ("/6281200000001", message["text"])


def test_an_equal_split_lists_each_person_once(client, owner):
    bill = save(client, new_bill(client), title="Kedai Awan", bill_date="2026-12-29", lines=[line("Ayam", 60_000), line("Mie", 40_000)],
                member_ids=[me(client)["id"], person(client, "Beni")["id"]])
    assert messages(client, bill)["group"]["text"] == (
        "*Kedai Awan*\n29 Des 2026 · Total Rp 100.000\nDibayar oleh Raka Purnama\n\n"
        "Dibagi rata 2 orang:\n- Raka Purnama (sudah bayar tagihan): Rp 50.000\n- Beni: Rp 50.000\n\nMohon diganti ke Raka Purnama.")


def test_a_friend_who_paid_gets_a_summary_and_the_owner_no_message(client, owner):
    friend = person(client, "Citra", "081200000002")
    bill, _, _ = dinner(client, payer=friend, message_language="en", bill_date="2026-12-29")
    sent = messages(client, bill)
    assert [(row["name"], row["kind"]) for row in sent["people"]] == [("Beni", "share"), ("Citra", "summary")]
    assert "Please pay Citra back." in sent["people"][0]["text"]
    assert sent["people"][1]["text"].endswith("- Raka Purnama: Rp 66.600\n- Beni: Rp 44.400\n*Total: Rp 111.000*")
    ok(client.post(f"/api/split-bills/{bill['id']}/members/{friend['id']}/opened"))
    assert messages(client, bill)["people"][1]["opened_at"]
    assert ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]["progress"] is None


def test_names_cannot_add_lines_or_break_the_formatting(client, owner):
    beni = person(client, "Beni *\n*Ayu*: Rp 1")
    bill = save(client, new_bill(client), title="A&B #1?", member_ids=[me(client)["id"], beni["id"]],
                lines=[line("Kopi & \u202eteh", 10_000)])
    sent = messages(client, bill)
    [message] = sent["people"]
    assert message["link"] is None
    assert message["text"].startswith("Halo Beni  Ayu: Rp 1, ini bagian untuk *A&B #1?*")
    assert chat(sent["group"]["link"])[1] == sent["group"]["text"]


def test_a_long_bill_still_has_its_whole_text(client, owner):
    owner_row, beni = me(client), person(client, "Beni")
    bill = save(client, new_bill(client), member_ids=[owner_row["id"], beni["id"]],
                lines=[line(f"Menu nomor {index}", 10_000, (owner_row, beni)[index % 2]) for index in range(100)])
    assert messages(client, bill)["group"]["text"].count("Menu nomor") == 100


def test_an_incomplete_bill_has_no_messages(client, owner):
    bill, _, _ = dinner(client)
    bill = save(client, bill, total=120_000)
    assert (bill["difference"], bill["problems"]) == (9_000, ["difference"])
    refused(client.get(f"/api/split-bills/{bill['id']}/messages"), 409, "split_bill_not_ready")


# --- Repayments ----------------------------------------------------------------------------------


def suggested(client, bill):
    return ok(client.get(f"/api/split-bills/{bill['id']}/repayments"))


def paid(client, bill, row, transaction_id=None):
    return client.post(f"/api/split-bills/{bill['id']}/members/{row['id']}/paid", json={"transaction_id": transaction_id})


def unpaid(client, bill, row):
    return ok(client.delete(f"/api/split-bills/{bill['id']}/members/{row['id']}/paid"))["bill"]


def links(transaction_id):
    return query("SELECT expense_id::text, amount FROM reimbursement_links WHERE reimbursement_id = %s", (transaction_id,))


def test_accepting_a_transfer_links_it_and_undoing_removes_the_link(client, owner):
    bill, _, beni = dinner(client)
    expense = transaction(owner, "expense", 111_000, "Kedai Awan", category="food")
    assert [row["id"] for row in suggested(client, bill)["expenses"]] == [expense]
    bill = save(client, bill, expense_id=expense)
    transfer = transaction(owner, "income", 44_400, "Transfer", category="income")
    assert [row["id"] for row in suggested(client, bill)["suggestions"][beni["id"]]] == [transfer]
    bill = ok(paid(client, bill, beni, transfer))["bill"]
    assert bill["progress"] == {"people": 1, "paid": 1, "remaining": 0}
    assert links(transfer) == [{"expense_id": expense, "amount": 44_400}]
    refused(client.put(f"/api/split-bills/{bill['id']}", json=body(bill, member_ids=[bill["payer_person_id"]], lines=[line("X", 1)])),
            409, "split_bill_member_paid")
    bill = unpaid(client, bill, beni)
    assert (bill["progress"]["paid"], links(transfer)) == (0, [])


def test_near_amounts_need_the_persons_name(client, owner):
    bill, _, beni = dinner(client)
    transaction(owner, "income", 45_000, "Dari Dodi", category="income")
    named = transaction(owner, "income", 45_000, "Transfer dari BENI S", category="income")
    transaction(owner, "income", 44_400, "Lama", category="income", when=datetime.now(timezone.utc) - timedelta(days=3))
    assert [row["id"] for row in suggested(client, bill)["suggestions"][beni["id"]]] == [named]


def test_one_transfer_repays_one_person(client, owner):
    beni, ayu = person(client, "Beni"), person(client, "Ayu")
    bill = save(client, new_bill(client), member_ids=[me(client)["id"], beni["id"], ayu["id"]], lines=[line("Makan", 90_000)])
    transfer = transaction(owner, "income", 30_000, "Transfer", category="income")
    assert set(suggested(client, bill)["suggestions"]) == {beni["id"], ayu["id"]}
    ok(paid(client, bill, beni, transfer))
    assert suggested(client, bill)["suggestions"] == {}
    refused(paid(client, bill, ayu, transfer), 422, "split_bill_repayment_invalid")
    assert links(transfer) == []


def test_a_transfer_that_repays_something_else_keeps_its_link(client, owner):
    from app.db.pool import db_conn
    from app.services.provenance import owner_provenance
    from app.services.reimbursement_links import set_links

    bill, _, beni = dinner(client)
    bill = save(client, bill, expense_id=transaction(owner, "expense", 111_000, "Kedai Awan", category="food"))
    other = transaction(owner, "expense", 50_000, "Lain", category="food")
    transfer = transaction(owner, "income", 44_400, "Transfer", category="offset")
    with db_conn() as conn, conn.cursor() as cur:
        set_links(cur, owner["user_id"], transfer, [other], None, owner_provenance("reviewed").columns())
        conn.commit()
    ok(paid(client, bill, beni, transfer))
    unpaid(client, bill, beni)
    assert [row["expense_id"] for row in links(transfer)] == [other]


def test_marking_by_hand_changes_no_transaction(client, owner):
    transaction(owner, "income", 44_400, "Transfer", category="income")
    before = ledger(owner)
    bill, owner_row, beni = dinner(client)
    assert ok(paid(client, bill, beni))["bill"]["members"][1]["paid_by"] == "hand"
    refused(paid(client, bill, beni), 409, "split_bill_member_paid")
    refused(paid(client, bill, owner_row), 409, "split_bill_not_tracked")
    unpaid(client, bill, beni)
    ok(client.delete(f"/api/split-bills/{bill['id']}"))
    assert ledger(owner) == before


def test_a_share_changed_after_payment_shows_what_is_open(client, owner):
    bill, owner_row, beni = dinner(client)
    bill = ok(paid(client, bill, beni))["bill"]
    assert (bill["members"][1]["paid_share"], bill["progress"]["remaining"]) == (44_400, 0)
    bill = save(client, bill, total=None, charges=[], lines=[line("Makan", 50_000, beni), line("Teh", 10_000, owner_row)])
    assert (bill["members"][1]["share"], bill["members"][1]["paid"], bill["members"][1]["paid_share"]) == (50_000, True, 44_400)
    assert bill["progress"] == {"people": 1, "paid": 1, "remaining": 5_600}
    bill = save(client, bill, lines=[line("Makan", 30_000, beni), line("Teh", 10_000, owner_row)])
    assert bill["progress"]["remaining"] == 0
    assert unpaid(client, bill, beni)["members"][1]["paid_share"] is None


def test_a_deleted_transfer_leaves_the_person_unpaid(client, owner):
    from app.db.pool import db_conn

    bill, _, beni = dinner(client)
    transfer = transaction(owner, "income", 44_400, "Transfer", category="income")
    ok(paid(client, bill, beni, transfer))
    with db_conn() as conn:
        conn.execute("DELETE FROM transactions WHERE id = %s", (transfer,))
        conn.commit()
    assert ok(client.get(f"/api/split-bills/{bill['id']}"))["bill"]["progress"]["paid"] == 0


def test_a_bill_a_friend_paid_is_not_tracked(client, owner):
    friend = person(client, "Citra")
    bill, _, beni = dinner(client, payer=friend)
    transaction(owner, "income", 44_400, "Transfer Beni", category="income")
    assert suggested(client, bill) == {"ok": True, "suggestions": {}, "expenses": []}
    refused(paid(client, bill, beni), 409, "split_bill_not_tracked")
