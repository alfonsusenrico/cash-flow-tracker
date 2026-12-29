import asyncio
import json
from dataclasses import replace
from unittest.mock import MagicMock

import httpx2
import pytest

from app.core.config import load_settings
from app.services.notification_context import load_context, sanitize_text
from app.services.notification_evidence import collect_facts
from app.services.openai_notification_provider import OpenAINotificationProvider, ProviderError, configuration_error
from app.services.prompt_language import load_prompt
from test_notification_interpretation import event, proposal


def run_provider(handler, *, model="gpt-5.6-luna", reasoning_effort="low", context=None):
    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(handler)) as transport:
            provider = OpenAINotificationProvider(
                transport,
                api_key="synthetic-test-credential",
                model=model,
                reasoning_effort=reasoning_effort,
            )
            return await provider.interpret(
                context or {"notification": "Synthetic payment"}, prompt=load_prompt("notification_interpretation", "id"),
            )
    return asyncio.run(run())


def envelope(data=None, *, status="completed"):
    return {
        "id": "resp_test",
        "object": "response",
        "created_at": 0,
        "status": status,
        "model": "gpt-5.6-luna",
        "output": [{
            "id": "msg_test",
            "type": "message",
            "status": "completed",
            "role": "assistant",
            "content": [{"type": "output_text", "text": json.dumps(data or proposal()), "annotations": []}],
        }],
    }


def test_provider_uses_toolless_strict_stored_false_responses_request():
    def handler(request):
        assert str(request.url) == "https://api.openai.com/v1/responses"
        payload = json.loads(request.content)
        assert payload["model"] == "gpt-5.6-luna"
        assert payload["reasoning"] == {"effort": "low"}
        assert payload["store"] is False
        assert payload["text"]["format"]["type"] == "json_schema"
        assert payload["text"]["format"]["strict"] is True
        assert "tools" not in payload
        return httpx2.Response(200, json=envelope())
    assert run_provider(handler).description == "Bayar Kedai Awan"


def test_bill_photos_are_sent_as_images_and_not_stored():
    seen = {}

    def handler(request):
        seen.update(json.loads(request.content))
        return httpx2.Response(200, json=envelope({
            "is_bill": True, "merchant": None, "date": None, "charges": [], "total": 5_000,
            "lines": [{"name": "Teh", "quantity": 1, "amount": 5_000}],
        }))

    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(handler)) as transport:
            provider = OpenAINotificationProvider(transport, api_key="synthetic-test-credential",
                                                   model="gpt-5.6-luna", reasoning_effort="low")
            return await provider.read_bill([b"one", b"two"], prompt="Synthetic prompt")

    assert asyncio.run(run()).total == 5_000
    content = seen["input"][0]["content"]
    assert [part["type"] for part in content] == ["input_text", "input_image", "input_image"]
    assert content[1]["image_url"] == "data:image/webp;base64,b25l"
    assert seen["store"] is False
    assert seen["max_output_tokens"] == 8192
    assert "tools" not in seen


@pytest.mark.parametrize("status,code,transient", [
    (401, "provider_access_denied", False), (403, "provider_access_denied", False),
    (400, "provider_request_rejected", False), (429, "provider_unavailable", True),
    (500, "provider_unavailable", True), (503, "provider_unavailable", True),
])
def test_safe_provider_errors_and_retry_after(status, code, transient):
    def handler(request):
        return httpx2.Response(status, headers={"Retry-After": "17"}, text="private echoed request content")
    with pytest.raises(ProviderError) as caught:
        run_provider(handler)
    assert caught.value.code == code
    assert caught.value.transient is transient
    assert "private" not in str(caught.value)
    if transient:
        assert caught.value.retry_after == 17


@pytest.mark.parametrize("response", [
    httpx2.Response(200, json=envelope(data="not JSON")),
    httpx2.Response(200, json={}),
    httpx2.Response(200, json=envelope(status="incomplete")),
    httpx2.Response(200, json=envelope({"invalid": "schema"})),
])
def test_invalid_outputs_are_not_repaired(response):
    with pytest.raises(ProviderError, match="provider_invalid_output"):
        run_provider(lambda request: response)


def test_transport_timeout_is_safe_and_retriable():
    def handler(request):
        raise httpx2.ReadTimeout("private request", request=request)
    with pytest.raises(ProviderError) as caught:
        run_provider(handler)
    assert caught.value.transient
    assert str(caught.value) == "provider_timeout"


def test_usage_is_accounted_even_when_output_is_incomplete():
    response = envelope(status="incomplete")
    response["usage"] = {"input_tokens": 120, "output_tokens": 40, "total_tokens": 160}

    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=response))) as transport:
            provider = OpenAINotificationProvider(transport, api_key="synthetic-test-credential",
                                                   model="gpt-5.6-luna", reasoning_effort="low")
            with pytest.raises(ProviderError, match="provider_invalid_output"):
                await provider.interpret(
                    {"notification": "Synthetic payment"}, prompt=load_prompt("notification_interpretation", "id"),
                )
            assert provider.last_usage == response["usage"]

    asyncio.run(run())


@pytest.mark.parametrize("model", ["gpt-5.6-terra", "gpt-5", "random-model"])
def test_operational_models_rejected_before_network(model):
    def handler(request):
        pytest.fail("Forbidden model sent a network request")
    with pytest.raises(ProviderError, match="provider_model_not_permitted"):
        run_provider(handler, model=model)


@pytest.mark.parametrize("reasoning_effort", ["medium", "high", "invalid"])
def test_unsupported_reasoning_is_rejected_before_network(reasoning_effort):
    with pytest.raises(ProviderError, match="provider_reasoning_not_permitted"):
        run_provider(lambda request: pytest.fail("Forbidden reasoning sent a network request"), reasoning_effort=reasoning_effort)


def test_missing_key_invalid_model_or_reasoning_do_not_break_settings(monkeypatch):
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("NOTIFICATION_AI_ENABLED", raising=False)
    settings = load_settings()
    assert configuration_error(settings) == "ai_disabled"
    assert configuration_error(replace(settings, notification_ai_enabled=True)) == "provider_credential_missing"
    assert configuration_error(replace(settings, notification_ai_enabled=True, notification_ai_model="gpt-5")) == "provider_model_not_permitted"
    assert configuration_error(replace(settings, notification_ai_enabled=True, notification_ai_reasoning_effort="medium")) == "provider_reasoning_not_permitted"
    assert "synthetic-test-credential" not in repr(replace(settings, openai_api_key="synthetic-test-credential"))


@pytest.mark.parametrize("name,value", [
    ("NOTIFICATION_AI_TIMEOUT", "bad"), ("NOTIFICATION_AI_TIMEOUT", "nan"),
    ("NOTIFICATION_AI_TIMEOUT", "90"), ("NOTIFICATION_AI_HISTORY_LIMIT", "bad"),
    ("NOTIFICATION_AI_HISTORY_LIMIT", "-1"),
])
def test_invalid_numeric_processor_settings_do_not_break_api_startup(monkeypatch, name, value):
    monkeypatch.setenv("NOTIFICATION_AI_ENABLED", "true")
    monkeypatch.setenv(name, value)
    loaded = load_settings()
    assert configuration_error(loaded) == "processor_configuration_invalid"


def test_redaction_retains_amount_but_not_private_identifiers():
    text = "Raka Purnama has sent Rp500000 to you. rekening 1234567890 email fake@example.test Bearer fake-token otp=654321"
    sanitized = sanitize_text(text, "Raka Purnama")
    assert "[SELF] has sent Rp500000" in sanitized
    for sensitive in ("Raka Purnama", "1234567890", "fake@example.test", "fake-token", "654321"):
        assert sensitive not in sanitized


def test_context_is_owner_scoped_bounded_and_uses_separate_candidates():
    cur = MagicMock()
    cur.fetchone.return_value = {"name": "Raka Purnama"}
    cur.fetchall.side_effect = [
        [{"id": "owned", "name": "BCA Operasional", "type": "bank", "parent_id": None}],
        [{"id": "category", "name": "Kategori Dinamis", "kind": "expense", "system_key": None}],
        [],
        [{"id": "recent", "description": "Toko Fiksi token=private-value", "merchant": None, "category_id": "category",
          "kakeibo": "want", "amount": 125000, "date": "2026-09-27", "owner_confirmed": True, "same_key": True}],
        [{"id": "outside-history", "type": "income", "amount": 125000}],
        [],
    ]
    result = load_context(cur, "owner", collect_facts(event()), history_limit=20)
    assert result["candidates"][0]["id"] == "outside-history"
    assert result["similar_history"][0]["description"].startswith("Toko Fiksi")
    assert result["similar_history"][0]["match"] == "same_key"
    assert "private-value" not in json.dumps(result, default=str)
    assert "device_id" not in result and "raw_extras" not in result
    for call in cur.execute.call_args_list:
        params = call.args[1]
        assert (params["user_id"] if isinstance(params, dict) else params[0]) == "owner"


def test_candidate_overflow_cannot_become_a_unique_match():
    cur = MagicMock()
    cur.fetchone.return_value = {}
    cur.fetchall.side_effect = [[], [], [], [], [{"id": str(index)} for index in range(51)], []]
    result = load_context(cur, "owner", collect_facts(event()))
    assert result["incomplete"] is True
    assert len(result["candidates"]) == 50


def test_provider_drops_model_category_for_movements():
    data = proposal(
        direction="internal_movement", direction_evidence="has been moved", account_id=None,
        source_account_id="00000000-0000-4000-8000-000000000003",
        target_account_id="00000000-0000-4000-8000-000000000005", kakeibo="saving",
    )

    def handler(request):
        return httpx2.Response(200, json=envelope(data))

    interpreted = run_provider(handler)
    assert interpreted.direction == "internal_movement"
    assert interpreted.category_id is None and interpreted.kakeibo is None


def test_provider_normalizes_income_kakeibo_to_none():
    data = proposal(direction="income", direction_evidence="has sent", kakeibo="need")

    def handler(request):
        return httpx2.Response(200, json=envelope(data))

    interpreted = run_provider(handler)
    assert interpreted.direction == "income"
    assert interpreted.kakeibo is None


def run_normalizer(handler, context):
    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(handler)) as transport:
            provider = OpenAINotificationProvider(
                transport, api_key="synthetic-test-credential", model="gpt-5.6-luna", reasoning_effort="low",
            )
            return await provider.normalize_purpose(context, prompt=load_prompt("purpose_normalization", "id"))
    return asyncio.run(run())


def test_purpose_normalizer_uses_its_own_strict_schema_and_prompt():
    sent = {}
    answer = {"merchant": "Arena Futsal", "description": "Sewa lapangan Arena Futsal", "category_id": "00000000-0000-4000-8000-000000000101",
              "kakeibo": "culture", "offset_category_id": None, "confidence": 0.8}

    def handler(request):
        sent.update(json.loads(request.content))
        return httpx2.Response(200, json=envelope(answer))

    result = run_normalizer(handler, {"answer": "sewa lapangan arena futsal", "_internal": "never-sent"})
    assert result.merchant == "Arena Futsal" and str(result.category_id).endswith("101")
    assert sent["text"]["format"]["name"] == "purpose_normalization" and sent["text"]["format"]["strict"] is True
    assert set(sent["text"]["format"]["schema"]["required"]) == set(answer)
    assert "never-sent" not in sent["input"] and "owner's own short note" in sent["instructions"]


def test_purpose_normalizer_rejects_invalid_output():
    def handler(request):
        return httpx2.Response(200, json=envelope({"merchant": None, "description": ""}))

    with pytest.raises(ProviderError) as error:
        run_normalizer(handler, {"answer": "kopi"})
    assert error.value.code == "provider_invalid_output"


def run_history(handler, context):
    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(handler)) as transport:
            provider = OpenAINotificationProvider(
                transport, api_key="synthetic-test-credential", model="gpt-5.6-luna", reasoning_effort="low",
            )
            return await provider.suggest_history(context, prompt=load_prompt("history_suggestions", "id"))
    return asyncio.run(run())


def test_history_suggestions_use_their_own_strict_schema_and_prompt():
    sent = {}
    answer = {"suggestions": [{
        "ref": "r1", "merchant": "Kedai Awan", "description": "Ngopi di Kedai Awan",
        "category_id": "00000000-0000-4000-8000-000000000102", "kakeibo": "want", "offset_category_id": None,
        "confidence": 0.85, "reason": "Sama dengan pilihan Anda untuk Kedai Awan",
    }]}

    def handler(request):
        sent.update(json.loads(request.content))
        return httpx2.Response(200, json=envelope(answer))

    result = run_history(handler, {"rows": [{"ref": "r1"}], "_internal": "never-sent"})
    assert result.suggestions[0].merchant == "Kedai Awan" and result.suggestions[0].kakeibo == "want"
    schema = sent["text"]["format"]
    assert schema["name"] == "history_suggestions" and schema["strict"] is True
    assert schema["schema"]["required"] == ["suggestions"]
    assert set(schema["schema"]["$defs"]["HistoryProposal"]["required"]) == set(answer["suggestions"][0])
    assert "never-sent" not in sent["input"] and "past rows in one personal-finance ledger" in sent["instructions"]


def test_history_suggestions_reject_invalid_output():
    def handler(request):
        return httpx2.Response(200, json=envelope({"suggestions": [{"ref": "r1"}]}))

    with pytest.raises(ProviderError) as error:
        run_history(handler, {"rows": []})
    assert error.value.code == "provider_invalid_output"


def raw_envelope(text: str, *, status="completed", incomplete_reason=None, refusal=None, output_tokens=40):
    content = []
    if text is not None:
        content.append({"type": "output_text", "text": text, "annotations": []})
    if refusal is not None:
        content.append({"type": "refusal", "refusal": refusal})
    body = envelope()
    body["status"] = status
    body["output"][0]["content"] = content
    body["usage"] = {"input_tokens": 3000, "output_tokens": output_tokens, "total_tokens": 3000 + output_tokens}
    if incomplete_reason:
        body["incomplete_details"] = {"reason": incomplete_reason}
    return body


def interpret_reply(body, *, capture=False):
    """Run `interpret` against one synthetic response; returns (proposal or error, provider)."""
    async def run():
        async with httpx2.AsyncClient(transport=httpx2.MockTransport(lambda request: httpx2.Response(200, json=body))) as transport:
            provider = OpenAINotificationProvider(
                transport, api_key="synthetic-test-credential", model="gpt-6-luna", reasoning_effort="none",
                capture_invalid_output=capture,
            )
            try:
                result = await provider.interpret(
                    {"notification": "Synthetic payment"}, prompt=load_prompt("notification_interpretation", "id"),
                )
            except ProviderError as error:
                result = error
            return result, provider
    return asyncio.run(run())


def complete_reply(**changes):
    return {**proposal(), "merchant": None, "mappings": [], **changes}


@pytest.mark.parametrize("changes", [
    {"category_id": None, "kakeibo": None},
    {"account_id": None},
])
def test_schema_valid_incomplete_record_is_not_an_invalid_output(changes):
    """Regression for the 2026-11-08 benchmark: the provider honoured the sent schema and the parser rejected it."""
    sent = {}

    def handler(request):
        sent.update(json.loads(request.content))
        return httpx2.Response(200, json=envelope(complete_reply(**changes)))

    interpreted = run_provider(handler)
    assert interpreted.outcome == "record"
    schema = sent["text"]["format"]["schema"]
    for field, value in changes.items():
        # The sent schema allows null for this field on every outcome.
        assert {"type": "null"} in schema["properties"][field]["anyOf"]
        assert getattr(interpreted, field) is value


def test_schema_mismatch_names_fields_and_error_types_without_values():
    body = raw_envelope(json.dumps(complete_reply(
        description="SENTINEL-DESCRIPTION " + "x" * 160, merchant="SENTINEL-MERCHANT",
        mappings=[{"role": "observed", "account_id": "SENTINEL-ID", "confidence": 0.5, "alternatives": []}],
        **{"SENTINEL-KEY": "SENTINEL-VALUE"},
    )), output_tokens=277)
    error, _ = interpret_reply(body)
    assert error.code == "provider_invalid_output"
    assert error.diagnosis.failure == "schema_mismatch"
    assert set(error.diagnosis.fields) == {
        "description:string_too_long", "mappings.0.account_id:uuid_parsing", "?:extra_forbidden",
    }
    assert error.diagnosis.output_tokens == 277
    assert "SENTINEL" not in json.dumps(error.diagnosis.as_dict()) and "SENTINEL" not in str(error)


@pytest.mark.parametrize("body,failure,reason", [
    (raw_envelope('{"outcome":', status="incomplete", incomplete_reason="max_output_tokens"), "incomplete", "max_output_tokens"),
    (raw_envelope('{"outcome":"record"', status="incomplete", incomplete_reason="content_filter"), "incomplete", "content_filter"),
    (raw_envelope(None, refusal="I cannot help with that."), "refusal", None),
    (raw_envelope(""), "empty_output", None),
    (raw_envelope("not JSON"), "json_decode", None),
    ({}, "malformed_response", None),
])
def test_each_invalid_output_class_is_diagnosed(body, failure, reason):
    error, _ = interpret_reply(body)
    assert error.code == "provider_invalid_output"
    assert (error.diagnosis.failure, error.diagnosis.incomplete_reason) == (failure, reason)


def test_incomplete_partial_text_is_never_parsed(monkeypatch):
    from app.services import openai_notification_provider as module
    parsed = []
    monkeypatch.setattr(module, "parse_output", lambda *args, **kwargs: parsed.append(args) or pytest.fail("parsed"))
    complete_json = json.dumps(complete_reply())
    error, _ = interpret_reply(raw_envelope(complete_json, status="incomplete", incomplete_reason="max_output_tokens"))
    assert error.diagnosis.failure == "incomplete" and parsed == []


def test_reply_text_is_kept_only_when_capture_is_enabled():
    text = json.dumps(complete_reply(description="y" * 5000))
    error, provider = interpret_reply(raw_envelope(text))
    assert error.diagnosis.failure == "schema_mismatch" and provider.last_invalid_output is None
    error, provider = interpret_reply(raw_envelope(text), capture=True)
    assert provider.last_invalid_output == text[:4000]
    _, provider = interpret_reply(raw_envelope(None, refusal="Synthetic refusal"), capture=True)
    assert provider.last_invalid_output == "Synthetic refusal"
    result, provider = interpret_reply(raw_envelope(json.dumps(complete_reply())), capture=True)
    assert result.outcome == "record" and provider.last_invalid_output is None


def test_only_the_synthetic_benchmark_enables_reply_capture():
    import pathlib
    import re
    backend = pathlib.Path(__file__).resolve().parents[1]
    enabling = sorted(
        str(path.relative_to(backend)) for path in backend.rglob("*.py")
        if "tests" not in path.parts and re.search(r"capture_invalid_output\s*=\s*True", path.read_text(encoding="utf-8"))
    )
    assert enabling == ["evaluation/notification_benchmark.py"]


def test_sibling_calls_share_the_diagnosis():
    def handler(request):
        return httpx2.Response(200, json=envelope({"suggestions": [{"ref": "r1"}]}))

    with pytest.raises(ProviderError) as error:
        run_history(handler, {"rows": []})
    assert error.value.diagnosis.failure == "schema_mismatch"
    assert "suggestions.0.description:missing" in error.value.diagnosis.fields
