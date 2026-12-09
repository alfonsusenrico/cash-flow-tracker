"""Owner-alias `[SELF]` redaction round-trip restoration tests.

All texts, aliases, domains, and amounts are synthetic. Provider calls are mocked.
"""
import json
from unittest.mock import AsyncMock
from uuid import uuid4

from app.services.capture_normalization import CaptureNormalization, validate_capture_normalization
from app.services.history_suggestions import HistorySuggestionBatch
from app.services.notification_context import restore_owner_names, sanitize_with_spans
from app.services.purpose_normalization import PurposeNormalization
from test_history_suggestions import add_row, ai, start, suggestion_rows  # noqa: F401 - fixture
from test_ingestion_memory_and_purpose import (  # noqa: F401 - fixtures
    GROCERIES, bca, memory_rows, owner as purpose_owner, tx_for,
)
from test_notification_processing_database import (  # noqa: F401 - fixtures
    enable_ai, ingest, notification_owner,
)
from test_text_capture import (  # noqa: F401 - fixtures
    captured, model_result, owner as capture_owner, use_provider,
)


def test_sanitize_with_spans_and_restore_single_domain_alias():
    sanitized, spans = sanitize_with_spans("renew domain rakapurnama.example", ["Raka Purnama", "rakapurnama"])
    assert sanitized == "renew domain [SELF].example"
    assert spans == ["rakapurnama"]

    assert restore_owner_names(
        "Renew domain [SELF].example", spans, raw_source="renew domain rakapurnama.example", max_length=160,
    ) == "Renew domain rakapurnama.example"
    assert restore_owner_names(
        "[self].example", spans, raw_source="renew domain rakapurnama.example", max_length=120,
    ) == "rakapurnama.example"


def test_restore_owner_names_handles_positional_ambiguous_and_hallucinated_markers():
    sanitized, spans = sanitize_with_spans("kado Raka untuk rakapurnama.example", ["Raka", "rakapurnama"])
    assert sanitized == "kado [SELF] untuk [SELF].example"
    assert spans == ["Raka", "rakapurnama"]

    assert restore_owner_names(
        "Kado [SELF] untuk [SELF].example", spans, raw_source="kado Raka untuk rakapurnama.example",
    ) == "Kado Raka untuk rakapurnama.example"
    # Ambiguous single marker when two distinct aliases were redacted falls back safely.
    assert restore_owner_names(
        "[SELF].example", spans, raw_source="kado Raka untuk rakapurnama.example", fallback=None,
    ) is None
    # Hallucinated marker with zero redacted spans falls back safely.
    assert restore_owner_names(
        "Pembayaran [SELF]", [], raw_source="beli kopi", fallback="beli kopi",
    ) == "beli kopi"
    assert restore_owner_names(
        "Pembayaran [UNTRUSTED_MARKER]", [], raw_source="beli kopi", fallback="beli kopi",
    ) == "beli kopi"
    # Literal [SELF] typed by the owner restores cleanly from [UNTRUSTED_MARKER].
    assert restore_owner_names(
        "Catatan [UNTRUSTED_MARKER]", [], raw_source="Catatan [SELF]", fallback="Catatan [SELF]",
    ) == "Catatan [SELF]"


def test_purpose_answer_keeps_outbound_redaction_and_restores_domain_locally(client, purpose_owner, monkeypatch):
    from app.db.pool import db_conn

    owner = purpose_owner
    with db_conn() as conn:
        conn.execute(
            "UPDATE users SET name_aliases = ARRAY['rakapurnama'] WHERE id = %s",
            (owner["user_id"],),
        )
        conn.commit()

    recorded = ingest(client, bca(GROCERIES, version="1.8.0"))["results"][0]
    question_id = recorded["question"]["question_id"]

    seen_contexts = []

    async def fake_normalize(context, *, prompt=None):
        seen_contexts.append(context)
        return PurposeNormalization.model_validate_json(json.dumps({
            "merchant": "[SELF].example",
            "description": "Renew domain [SELF].example",
            "category_id": owner["belanja"],
            "kakeibo": "need",
            "offset_category_id": None,
            "confidence": 0.94,
        }))

    provider = AsyncMock()
    provider.normalize_purpose.side_effect = fake_normalize
    use_provider(monkeypatch, provider)

    response = client.post(
        f"/api/ingest/notifications/{recorded['event_id']}/answer-purpose",
        json={
            "question_id": question_id,
            "reply_id": str(uuid4()),
            "text": "renew domain rakapurnama.example",
        },
    )
    assert response.status_code == 200, response.text
    assert seen_contexts
    assert seen_contexts[0]["answer"] == "renew domain [SELF].example"
    assert "rakapurnama" not in json.dumps(seen_contexts[0]).lower()

    tx = tx_for(recorded["event_id"])
    assert tx["name"] == "Renew domain rakapurnama.example"
    assert tx["merchant"] == "rakapurnama.example"
    assert "[SELF]" not in tx["name"]

    memories = memory_rows(owner)
    assert memories
    assert all("[SELF]" not in (row["notes"] or "") for row in memories.values())
    assert all("[SELF]" not in (row["display_merchant"] or "") for row in memories.values())


def test_purpose_answer_falls_back_when_model_hallucinates_self_marker(client, purpose_owner, monkeypatch):
    owner = purpose_owner
    recorded = ingest(client, bca(GROCERIES, version="1.8.0"))["results"][0]
    question_id = recorded["question"]["question_id"]

    provider = AsyncMock()
    provider.normalize_purpose.return_value = PurposeNormalization.model_validate_json(json.dumps({
        "merchant": "[SELF]",
        "description": "Belanja [SELF]",
        "category_id": owner["belanja"],
        "kakeibo": "need",
        "offset_category_id": None,
        "confidence": 0.9,
    }))
    use_provider(monkeypatch, provider)

    response = client.post(
        f"/api/ingest/notifications/{recorded['event_id']}/answer-purpose",
        json={"question_id": question_id, "reply_id": str(uuid4()), "text": "beli kopi pagi"},
    )
    assert response.status_code == 200, response.text
    tx = tx_for(recorded["event_id"])
    assert tx["name"] == "beli kopi pagi"
    assert tx["merchant"] is None


def test_text_capture_restores_owner_domain_and_guards_tags_and_item_group(client, capture_owner, monkeypatch):
    from app.db.pool import db_conn

    owner = capture_owner
    with db_conn() as conn:
        conn.execute(
            "UPDATE users SET name_aliases = ARRAY['rakapurnama'] WHERE id = %s",
            (owner["user_id"],),
        )
        conn.commit()

    seen_contexts = []

    async def fake_capture(context, *, prompt=None):
        seen_contexts.append(context)
        return CaptureNormalization.model_validate_json(json.dumps({
            "merchant": "[SELF].example",
            "description": "Renew domain [SELF].example",
            "type": "expense",
            "type_confidence": 0.95,
            "category_id": owner["pulsa"],
            "kakeibo": "need",
            "category_confidence": 0.94,
            "account_id": owner["cash"],
            "account_confidence": 0.9,
            "time": {"span": None, "local_datetime": None, "confidence": 0.0},
            "tags": [{"tag_id": None, "new_name": "[SELF]", "span": "[SELF].example"}],
            "item_group": {"group": "[self]", "span": "[SELF].example"},
        }))

    provider = AsyncMock()
    provider.normalize_capture.side_effect = fake_capture
    use_provider(monkeypatch, provider)

    result = captured(client, "renew domain rakapurnama.example 150k tunai")
    assert result["status"] == "recorded", result
    assert seen_contexts
    assert "[SELF]" in seen_contexts[0]["text"]
    assert "rakapurnama" not in json.dumps(seen_contexts[0]).lower()
    assert result["transaction"]["name"] == "Renew domain rakapurnama.example"
    assert result["transaction"]["merchant"] == "rakapurnama.example"


def test_capture_normalization_drops_unrestorable_self_tag_and_item_group():
    category_id = str(uuid4())
    account_id = str(uuid4())
    context = {
        "text": "kopi 25k tunai #tag",
        "facts": {"amount": 25000},
        "categories": [{"id": category_id, "name": "Jajan", "kind": "expense", "default_kakeibo": "want"}],
        "accounts": [{"id": account_id, "label": "Tunai"}],
        "tags": [],
        "item_groups": [],
    }
    raw_result = CaptureNormalization.model_validate_json(json.dumps({
        "merchant": "[SELF]",
        "description": "Kopi [SELF]",
        "type": "expense",
        "type_confidence": 0.95,
        "category_id": category_id,
        "kakeibo": "want",
        "category_confidence": 0.9,
        "account_id": account_id,
        "account_confidence": 0.9,
        "time": {"span": None, "local_datetime": None, "confidence": 0.0},
        "tags": [{"tag_id": None, "new_name": "[SELF]", "span": "#tag"}],
        "item_group": {"group": "[self]", "span": "kopi"},
    }))
    validated = validate_capture_normalization(
        raw_result, context, raw_text="kopi 25k tunai #tag", redacted_spans=(),
    )
    assert validated["merchant"] is None
    assert validated["description"] is None
    assert validated["tags"] == []
    assert validated["item_group"] is None


def test_history_suggestions_restores_redacted_owner_domain(client, purpose_owner, ai):
    from app.db.pool import db_conn

    owner = purpose_owner
    with db_conn() as conn:
        conn.execute(
            "UPDATE users SET name_aliases = ARRAY['rakapurnama'] WHERE id = %s",
            (owner["user_id"],),
        )
        conn.commit()

    tx_id = add_row(
        owner,
        name="Renew domain rakapurnama.example",
        merchant="rakapurnama.example",
        category="belanja",
        amount=150000,
    )

    seen_contexts = []

    async def fake_suggest(context, *, prompt=None):
        seen_contexts.append(context)
        return HistorySuggestionBatch.model_validate_json(json.dumps({
            "suggestions": [{
                "ref": "r1",
                "merchant": "[SELF].example",
                "description": "Perpanjang domain [SELF].example",
                "category_id": owner["jajan"],
                "kakeibo": "want",
                "offset_category_id": None,
                "confidence": 0.92,
                "reason": "Domain pribadi",
            }],
        }))

    ai.suggest_history.side_effect = fake_suggest

    started = start(client)
    assert started.status_code == 200, started.text

    assert seen_contexts
    assert "rakapurnama" not in json.dumps(seen_contexts[0]).lower()
    assert "[SELF]" in json.dumps(seen_contexts[0])

    rows = suggestion_rows(owner)
    assert len(rows) == 1
    assert str(rows[0]["transaction_id"]) == tx_id
    assert rows[0]["proposed_notes"] == "Perpanjang domain rakapurnama.example"
    assert rows[0]["proposed_merchant"] == "rakapurnama.example"
