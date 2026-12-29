"""The owner's corrections of typed entries teach their phrase and item (follow-owner-pillar).

All texts, names and amounts are synthetic; provider calls are mocked.
"""
from pathlib import Path
from uuid import uuid4

import pytest

from app.db.pool import db_conn
from test_notification_processing_database import notification_owner  # noqa: F401 - fixture
from test_text_capture import (  # noqa: F401 - fixture
    answered, captured, memory, model_result, owner, provider_with, query, remember, use_provider,
)

V62 = Path(__file__).resolve().parents[2] / "db/migrations/V62__teach_phrases_past_corrections.sql"
MEMORY_VALUES = ("display_merchant", "notes", "category_id", "kakeibo_type", "offset_category_id", "account_id", "source")


def food(owner, *, pillar="want", category="makan", merchant=None):
    return model_result(owner, category=category, kakeibo=pillar, merchant=merchant, description="Bubur")


def record(client, text):
    capture = captured(client, text)
    assert capture["status"] == "recorded", capture["question"]
    return capture


def edit(client, capture, **fields):
    response = client.patch(f"/api/transactions/{capture['transaction']['id']}", json=fields)
    assert response.status_code == 200, response.text


def pillar(capture):
    return query("SELECT kakeibo_type FROM transactions WHERE id = %s", (capture["transaction"]["id"],))[0]["kakeibo_type"]


def memory_values(owner, key):
    row = memory(owner, key)
    return {name: row[name] for name in MEMORY_VALUES} if row else None


# --- Corrections reach the phrase -----------------------------------------------------------------


@pytest.mark.parametrize("text, merchant, asks_account", [
    ("bubur kedai awan 10rb tunai", "Kedai Awan", False),
    ("bubur ayam 10rb", None, True),
    ("bubur ayam 10rb tunai", None, False),
])
def test_a_corrected_pillar_is_used_for_the_same_phrase(client, owner, monkeypatch, text, merchant, asks_account):
    provider = use_provider(monkeypatch, provider_with(food(owner, merchant=merchant)))
    first = captured(client, text)
    if asks_account:
        first = answered(client, first, account_id=owner["cash"])
    assert pillar(first) == "want"
    edit(client, first, kakeibo_type="need")
    second = record(client, text)
    assert pillar(second) == "need" and second["transaction"]["classified_by"] == "rule"
    assert second["transaction"]["account_id"] == owner["cash"]
    assert provider.normalize_capture.await_count == 1


def test_a_corrected_category_and_name_are_used_for_the_same_phrase(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    edit(client, record(client, "bubur ayam 10rb tunai"), category_id=owner["jajan"], notes="Bubur sore")
    learned = memory(owner, "merchant:bubur ayam")
    assert (learned["source"], str(learned["category_id"]), learned["notes"]) == ("owner", owner["jajan"], "Bubur sore")
    assert str(learned["account_id"]) == owner["cash"]
    [label] = query("SELECT match_key FROM classification_feedback WHERE user_id = %s AND kind = 'correction'",
                    (owner["user_id"],))
    assert label["match_key"] == "merchant:bubur ayam"


@pytest.mark.parametrize("path, body", [
    ("/api/classification/transactions", {"kakeibo_type": "need"}),
    ("/api/transactions/bulk", {"action": "set_category", "kakeibo_type": "need"}),
])
def test_corrections_of_several_entries_teach_each_phrase(client, owner, monkeypatch, path, body):
    use_provider(monkeypatch, provider_with(food(owner)))
    captures = [record(client, f"{item} 10rb tunai") for item in ("bubur ayam", "soto ayam")]
    if "action" in body:
        body = {**body, "category_id": owner["makan"]}
    response = client.post(path, json={**body, "transaction_ids": [row["transaction"]["id"] for row in captures]})
    assert response.status_code == 200, response.text
    for key in ("merchant:bubur ayam", "merchant:soto ayam"):
        assert (memory(owner, key)["source"], memory(owner, key)["kakeibo_type"]) == ("owner", "need")


def test_undoing_a_bulk_correction_restores_the_phrase(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    capture = record(client, "bubur ayam 10rb tunai")
    before = memory_values(owner, "merchant:bubur ayam")
    response = client.post("/api/transactions/bulk", json={
        "action": "set_category", "category_id": owner["jajan"], "kakeibo_type": "need",
        "transaction_ids": [capture["transaction"]["id"]],
    })
    assert response.status_code == 200, response.text
    assert memory_values(owner, "merchant:bubur ayam") != before
    undone = client.post("/api/review/undo", json={"undo_token": response.json()["undo_token"]})
    assert undone.status_code == 200, undone.text
    assert memory_values(owner, "merchant:bubur ayam") == before


def test_a_row_with_a_notification_keeps_the_notification_key(client, owner, monkeypatch):
    from app.services.merchant_memory import transaction_event_key

    use_provider(monkeypatch, provider_with(food(owner)))
    transaction_id = record(client, "bubur ayam 10rb tunai")["transaction"]["id"]
    with db_conn() as conn, conn.transaction(force_rollback=True), conn.cursor() as cur:
        assert transaction_event_key(cur, owner["user_id"], transaction_id)["match_key"] == "merchant:bubur ayam"
        cur.execute(
            """INSERT INTO notification_events (user_id, device_id, package_name, post_time, payload_hash,
                   transaction_id, interpretation)
               VALUES (%s, 'synthetic', 'com.bca.mybca.omni.android', NOW(), %s, %s, '{"match_key": "merchant:kedai awan"}')""",
            (owner["user_id"], uuid4().hex, transaction_id),
        )
        assert transaction_event_key(cur, owner["user_id"], transaction_id)["match_key"] == "merchant:kedai awan"
        assert transaction_event_key(cur, str(uuid4()), transaction_id) == {}


@pytest.mark.parametrize("corrected", [False, True])
def test_a_row_that_becomes_a_transfer_drops_only_the_automatic_memory(client, owner, monkeypatch, corrected):
    from app.services.merchant_memory import retire_automatic_memory

    use_provider(monkeypatch, provider_with(food(owner)))
    capture = record(client, "bubur ayam 10rb tunai")
    if corrected:
        edit(client, capture, kakeibo_type="need")
    with db_conn() as conn, conn.cursor() as cur:
        retire_automatic_memory(cur, owner["user_id"], [capture["transaction"]["id"]])
        conn.commit()
    assert (memory(owner, "merchant:bubur ayam") is not None) == corrected


# --- Pillar per item ------------------------------------------------------------------------------


def test_agreeing_corrections_carry_over_to_a_new_phrase(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    for item in ("ayam", "ikan"):
        edit(client, record(client, f"bubur {item} 10rb tunai"), kakeibo_type="need")
    new = record(client, "bubur telur 10rb tunai")
    assert pillar(new) == "need" and new["transaction"]["classified_by"] == "ai"


def test_one_exception_among_many_changes_nothing(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner, pillar="need")))
    captures = [record(client, f"bubur {item} 10rb tunai") for item in ("a1", "ayam", "ikan", "sapi", "kacang", "telur", "tahu")]
    edit(client, captures[1], kakeibo_type="want")
    assert pillar(record(client, "bubur udang 10rb tunai")) == "need"


def test_the_model_does_not_confirm_itself(client, owner, monkeypatch):
    provider = use_provider(monkeypatch, provider_with(food(owner)))
    for item in ("ayam", "ikan", "sapi"):
        record(client, f"bubur {item} 10rb tunai")
    provider.normalize_capture.return_value = food(owner, pillar="need")
    assert pillar(record(client, "bubur telur 10rb tunai")) == "need"


def test_another_category_is_left_to_the_model(client, owner, monkeypatch):
    provider = use_provider(monkeypatch, provider_with(food(owner)))
    for item in ("ayam", "ikan"):
        edit(client, record(client, f"bubur {item} 10rb tunai"), kakeibo_type="need")
    provider.normalize_capture.return_value = food(owner, category="jajan")
    assert pillar(record(client, "bubur telur 10rb tunai")) == "want"


def test_a_category_wide_pillar_is_not_a_decision_about_an_item(client, owner, monkeypatch):
    with db_conn() as conn:
        conn.execute("UPDATE categories SET kakeibo_type = NULL WHERE id = %s", (owner["makan"],))
        conn.commit()
    provider = use_provider(monkeypatch, provider_with(food(owner, pillar=None)))
    for item in ("ayam", "ikan", "sapi"):
        record(client, f"bubur {item} 10rb tunai")
    changed = client.post(f"/api/classification/categories/{owner['makan']}", json={"kakeibo_type": "need"})
    assert changed.status_code == 200, changed.text
    provider.normalize_capture.return_value = food(owner)
    assert pillar(record(client, "bubur telur 10rb tunai")) == "want"


def test_an_answered_category_is_a_decision_about_the_item(client, owner, monkeypatch):
    provider = use_provider(monkeypatch, provider_with(food(owner, category=None, pillar=None)))
    for item in ("ayam", "ikan"):
        asked = captured(client, f"bubur {item} 10rb tunai")
        assert answered(client, asked, category_id=owner["makan"], kakeibo="culture")["status"] == "recorded"
    provider.normalize_capture.return_value = food(owner)
    assert pillar(record(client, "bubur telur 10rb tunai")) == "culture"


def test_the_category_question_offers_the_item_pillar(client, owner, monkeypatch):
    provider = use_provider(monkeypatch, provider_with(food(owner)))
    for item in ("ayam", "ikan"):
        edit(client, record(client, f"bubur {item} 10rb tunai"), kakeibo_type="need")
    provider.normalize_capture.return_value = model_result(owner, category="makan", confidence=0.4, kakeibo="want",
                                                           description="Bubur")
    question = captured(client, "bubur telur 10rb tunai")["question"]
    offered = {option["category_id"]: option["kakeibo"] for option in question["options"]}
    assert question["type"] == "category" and offered[owner["makan"]] == "need" and offered[owner["jajan"]] == "want"


def test_undone_deleted_and_older_entries_are_no_evidence(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    corrected = [record(client, f"bubur {item} 10rb tunai") for item in ("ayam", "ikan")]
    for capture in corrected:
        edit(client, capture, kakeibo_type="need")
    assert item_pillar(owner, "makan") == "need"
    assert client.delete(f"/api/transactions/{corrected[0]['transaction']['id']}").status_code == 200
    with db_conn() as conn:
        conn.execute("UPDATE text_captures SET status = 'undone' WHERE id = %s", (corrected[1]["id"],))
        conn.commit()
    assert item_pillar(owner, "makan") is None
    with db_conn() as conn:
        conn.execute("UPDATE text_captures SET status = 'recorded', recorded_at = NOW() - INTERVAL '90 days' WHERE id = %s",
                     (corrected[1]["id"],))
        conn.execute("UPDATE transactions SET updated_at = NOW() - INTERVAL '90 days' WHERE id = %s",
                     (corrected[1]["transaction"]["id"],))
        conn.commit()
    assert item_pillar(owner, "makan") == "need"
    for number in range(10):
        record(client, f"bubur kedai{'abcdefghij'[number]} 10rb tunai")
    assert item_pillar(owner, "makan") is None


def item_pillar(owner, category):
    from app.services.item_learning import item_pillars

    with db_conn() as conn, conn.cursor() as cur:
        return item_pillars(cur, owner["user_id"], "bubur").get(owner[category])


# --- Corrections made before the upgrade ----------------------------------------------------------


def stale(owner, key, pillar_value="want", source="owner"):
    """The memory as the earlier version left it: the model's pillar, untouched by the correction."""
    with db_conn() as conn:
        conn.execute("UPDATE merchant_memory SET kakeibo_type = %s, source = %s WHERE user_id = %s AND match_key = %s",
                     (pillar_value, source, owner["user_id"], key))
        conn.commit()


def upgrade():
    with db_conn() as conn:
        written = conn.execute(V62.read_text()).rowcount
        conn.commit()
    return written


def transactions(owner):
    return query("SELECT * FROM transactions WHERE user_id = %s ORDER BY id", (owner["user_id"],))


def test_the_upgrade_teaches_past_corrections_once(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    edit(client, record(client, "bubur ayam 10rb tunai"), kakeibo_type="need")
    record(client, "soto ayam 10rb tunai")
    stale(owner, "merchant:bubur ayam")
    ledger, untouched = transactions(owner), memory(owner, "merchant:soto ayam")
    upgrade()
    learned = memory(owner, "merchant:bubur ayam")
    assert (learned["source"], learned["kakeibo_type"], str(learned["account_id"])) == ("owner", "need", owner["cash"])
    assert memory(owner, "merchant:soto ayam") == untouched
    assert transactions(owner) == ledger
    assert upgrade() == 0
    assert memory(owner, "merchant:bubur ayam") == learned
    assert pillar(record(client, "bubur ayam 10rb tunai")) == "need"


def test_the_upgrade_takes_the_latest_correction(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    first, second = (record(client, "bubur ayam 10rb tunai") for _ in range(2))
    edit(client, second, kakeibo_type="culture")
    edit(client, first, kakeibo_type="need")
    stale(owner, "merchant:bubur ayam")
    upgrade()
    assert memory(owner, "merchant:bubur ayam")["kakeibo_type"] == "need"


@pytest.mark.parametrize("case", ["transfer", "undone_capture", "undone_correction", "answered_since"])
def test_the_upgrade_skips_what_no_longer_counts(client, owner, monkeypatch, case):
    provider = use_provider(monkeypatch, provider_with(food(owner)))
    capture = record(client, "bubur ayam 10rb tunai")
    transaction_id = capture["transaction"]["id"]
    edit(client, capture, kakeibo_type="need")
    stale(owner, "merchant:bubur ayam", source="ai")
    if case == "answered_since":
        provider.normalize_capture.return_value = food(owner, category=None, pillar=None)
        asked = captured(client, "bubur ayam 10rb tunai")
        answered(client, asked, category_id=owner["makan"], kakeibo="culture")
    with db_conn() as conn:
        if case == "transfer":
            conn.execute("UPDATE transactions SET movement_id = %s, movement_role = 'outbound' WHERE id = %s",
                         (str(uuid4()), transaction_id))
        if case == "undone_capture":
            conn.execute("UPDATE text_captures SET status = 'undone' WHERE id = %s", (capture["id"],))
        if case == "undone_correction":
            conn.execute(
                """INSERT INTO classification_feedback (user_id, kind, reverts_feedback_id)
                   SELECT user_id, 'undo', id FROM classification_feedback
                   WHERE user_id = %s AND kind = 'correction'""", (owner["user_id"],))
        conn.commit()
    before = memory(owner, "merchant:bubur ayam")
    upgrade()
    assert memory(owner, "merchant:bubur ayam") == before


def test_the_upgrade_keeps_owners_apart(client, owner, monkeypatch):
    use_provider(monkeypatch, provider_with(food(owner)))
    edit(client, record(client, "bubur ayam 10rb tunai"), kakeibo_type="need")
    stale(owner, "merchant:bubur ayam")
    with db_conn() as conn:
        other = conn.execute("INSERT INTO users (username, password_hash, invite_code) VALUES (%s, 'x', 'x') RETURNING id",
                             (f"other_{uuid4().hex[:8]}",)).fetchone()["id"]
        category = conn.execute("INSERT INTO categories (user_id, name, kind) VALUES (%s, 'Makan', 'expense') RETURNING id",
                                (other,)).fetchone()["id"]
        conn.execute("""INSERT INTO merchant_memory (user_id, match_key, key_kind, category_id, kakeibo_type, source)
                        VALUES (%s, 'merchant:bubur ayam', 'merchant', %s, 'want', 'owner')""", (other, category))
        conn.commit()
    upgrade()
    assert memory({"user_id": other}, "merchant:bubur ayam")["kakeibo_type"] == "want"
    assert memory(owner, "merchant:bubur ayam")["kakeibo_type"] == "need"
