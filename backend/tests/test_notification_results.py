"""Several notification results in one request (serve-results-in-one-request). All data is synthetic."""
import logging
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

from test_ingestion_memory_and_purpose import (  # noqa: F401 - fixtures
    GROCERIES, KEDAI, SHOPPING, answer, bca, event_row, notification_owner, open_question, owner, result_of,
)
from test_notification_processing_database import ingest, notification
from test_notification_sender import transfer

URL = "/api/ingest/notifications/results"


def results(client, *event_ids):
    response = client.post(URL, json={"event_ids": list(event_ids)})
    assert response.status_code == 200, response.text
    return response.json()


def state_of(event_ids):
    return [(row["processing_state"], row["active_question"], row["transaction_id"])
            for row in map(event_row, event_ids)]


def test_each_result_equals_the_single_request_in_the_order_asked(client, owner):
    question, _ = open_question(client, owner)
    shop = ingest(client, {**notification(KEDAI), "source_version": "1.8.0"})["results"][0]["event_id"]
    sender = ingest(client, transfer())["results"][0]["event_id"]
    asked = [sender, question, shop]
    before = state_of(asked)

    body = results(client, *asked)

    assert body == {"ok": True, "results": [result_of(client, event) for event in asked], "missing": [], "failed": []}
    assert {item["status"] for item in body["results"]} >= {"recorded", "needs_confirmation"}
    assert state_of(asked) == before


def test_questions_answered_on_the_web_come_back_without_a_question(client, owner):
    asked = [open_question(client, owner, text) for text in (GROCERIES, SHOPPING, "You spent IDR 61,000.00 at Shopping.")]
    for event_id, question in asked[:2]:
        body = {"question_id": question["question_id"], "reply_id": str(uuid4()),
                "text": "belanja bulanan"}
        assert answer(client, event_id, body).status_code == 200

    found = results(client, *(event_id for event_id, _ in asked))["results"]

    assert ["question" in item for item in found] == [False, False, True]
    assert found[2]["question"]["question_id"] == asked[2][1]["question_id"]


def test_unknown_and_foreign_ids_are_missing_and_repeated_ids_answer_once(client, owner):
    from app.db.pool import db_conn

    mine, _ = open_question(client, owner)
    foreign, _ = open_question(client, owner, SHOPPING)
    other, unknown = str(uuid4()), str(uuid4())
    with db_conn() as conn:
        conn.execute("INSERT INTO users (id, username, name, password_hash, invite_code) VALUES (%s, %s, 'Sari', 'synthetic-hash', 'TEST')",
                     (other, f"other_{uuid4().hex}"))
        conn.execute("UPDATE notification_events SET user_id = %s, transaction_id = NULL WHERE id = %s", (other, foreign))
        conn.commit()

    body = results(client, foreign, mine, unknown, mine)

    assert [item["event_id"] for item in body["results"]] == [mine]
    assert body["missing"] == [foreign, unknown] and body["failed"] == []


@pytest.mark.parametrize("version,fields", [("1.7.0", False), ("1.8.0", True)])
def test_older_companions_get_no_question_or_review_status(client, owner, version, fields):
    event_id = ingest(client, bca(GROCERIES, version=version))["results"][0]["event_id"]
    item = results(client, event_id)["results"][0]
    assert ("question" in item, "review_status" in item) == (fields, fields)


@pytest.mark.parametrize("event_ids", [[], [str(uuid4()) for _ in range(101)], ["not-an-id"], None])
def test_invalid_lists_are_refused(client, owner, event_ids):
    assert client.post(URL, json={"event_ids": event_ids}).status_code == 422


def test_a_hundred_ids_are_accepted(client, owner):
    assert len(results(client, *(str(uuid4()) for _ in range(100)))["missing"]) == 100


def test_one_unreadable_event_does_not_withhold_the_others(client, owner, monkeypatch, caplog):
    from app.services import notification_results

    broken, _ = open_question(client, owner)
    fine, _ = open_question(client, owner, SHOPPING)
    read = notification_results.compact_result

    def unreadable(cur, event):
        if str(event["id"]) == broken:
            cur.execute("SELECT 1 / 0")
        return read(cur, event)

    monkeypatch.setattr(notification_results, "compact_result", unreadable)
    with caplog.at_level(logging.WARNING):
        body = results(client, broken, fine)

    assert [item["event_id"] for item in body["results"]] == [fine]
    assert body["failed"] == [{"event_id": broken, "error_code": "result_unreadable"}] and body["missing"] == []
    assert "DivisionByZero" in caplog.text and "187" not in caplog.text


def test_the_request_needs_a_companion_or_a_session(client):
    # The shared client can hold a login from another test file.
    anonymous = TestClient(client.app, base_url="https://testserver")
    body = {"event_ids": [str(uuid4())]}
    assert anonymous.post(URL, json=body).status_code == 401
    assert anonymous.post(URL, json=body, headers={"Authorization": "Bearer cfk_not-a-real-key"}).status_code == 401


def test_the_contract_is_published(client):
    operation = client.app.openapi()["paths"][URL]["post"]
    schema = client.app.openapi()["components"]["schemas"]["NotificationResultsRequest"]["properties"]["event_ids"]
    assert (schema["minItems"], schema["maxItems"]) == (1, 100)
    assert {"200", "422"} <= set(operation["responses"])
