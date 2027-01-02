"""The owner's answer to "Belanja apa?" for money set aside (ask-purchase-behind-set-aside D4-D8).

Words are read the way Catat reads them, but the question already fixed the account, the amount's ceiling and
the time. Every answer renews the question's id, so a late or repeated answer can never record a purchase twice.
"""

from __future__ import annotations

import logging
from functools import partial
from uuid import uuid4

from psycopg.types.json import Jsonb

from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.i18n import account_language
from app.services.capture_resolution import (
    LEGACY_QUESTION_TYPES, capture_facts, capture_key, classification_for, memory_state, needs_classification,
    resolved_time,
)
from app.services.item_learning import decide_item_group, forget_item_group, known_item_group, remember_item_group
from app.services.ledger_mutations import lock_owned_accounts
from app.services.merchant_memory import insert_feedback, snapshot_rows
from app.services.plan_occurrences import request_plan_linking
from app.services.purpose_questions import answer_response, locked_event, validate_answer_body
from app.services.review_undo import ActionRecorder, null_token
from app.services.set_aside import (
    MOVE_COLUMNS, MOVES_SQL, NOT_PURCHASE, all_suggestions, link_purchase, lock_account, match_purchases, open_moves,
    purchase_history,
)
from app.services.set_aside_matching import NEAR_AMOUNT
from app.services.text_capture import (
    ModelReading, insert_capture, learn, model_request, now, read_with_model, record_row, row_states,
)

logger = logging.getLogger(__name__)

# What the typed words alone can give a purchase: its name, category and pillar.
PURCHASE_KIND = "expense"


def belongs_here(user_id: str, event_id: str, question_id: str) -> bool:
    """Whether this answer is for a set-aside question of the event, now or when it was given."""
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT 1 FROM set_aside_moves
                   WHERE user_id = %s AND event_id = %s
                     AND (question_id = %s::uuid OR replies @> %s)""",
                (user_id, event_id, question_id, Jsonb([{"question_id": question_id}])),
            )
            return cur.fetchone() is not None


def locked_move(cur, user_id: str, event_id: str) -> dict:
    """The move an answer is about, with its credit account and links locked in the order every writer uses."""
    cur.execute("SELECT transaction_id, credit_account_id FROM set_aside_moves WHERE user_id = %s AND event_id = %s",
                (user_id, event_id))
    found = cur.fetchone()
    if not found:
        raise api_error(409, ErrorCode.STALE_QUESTION)
    credit_id = str(found["credit_account_id"])
    lock_owned_accounts(cur, user_id, [credit_id], include_archived=True)
    lock_account(cur, user_id, credit_id)
    cur.execute(f"SELECT {MOVE_COLUMNS} FROM {MOVES_SQL} WHERE move.user_id = %s AND move.transaction_id = %s",
                (user_id, found["transaction_id"]))
    return cur.fetchone()


def stored_reply(move: dict, answer: dict) -> dict | None:
    """The same answer sent before; a different body under its id, or one that was undone, is refused."""
    reply = next((item for item in move["replies"] if item["reply_id"] == answer["reply_id"]), None)
    if reply is None:
        return None
    if any(reply[field] != answer[field] for field in ("question_id", "suggestion_id", "text")):
        raise api_error(409, ErrorCode.PURPOSE_ANSWER_CONFLICT)
    if reply.get("undone"):
        raise api_error(409, ErrorCode.PURPOSE_ANSWER_UNDONE)
    return reply


def checked_move(cur, user_id: str, event_id: str, move: dict, answer: dict) -> None:
    still_open = any(item["transaction_id"] == move["transaction_id"] for item in open_moves(cur, user_id, event_id=event_id))
    if not still_open or str(move["question_id"]) != answer["question_id"]:
        raise api_error(409, ErrorCode.STALE_QUESTION)


def outcome(cur, user_id: str, event: dict, reply: dict) -> dict:
    """The event's result and the purchase this reply recorded or named; "Bukan belanja" has none."""
    from app.services.notification_processing import compact_result

    summary = None
    if reply["purchase_id"]:
        purchase = {"user_id": user_id, "transaction_id": reply["purchase_id"], "interpretation": None}
        summary = answer_response(cur, purchase, {})["answer"]
        if summary and summary["review_status"] == "reviewed":
            summary["status"] = "applied"
    return {"result": compact_result(cur, event), "answer": summary}


# --- Reading the words ------------------------------------------------------------------------------


def typed_request(text: str, reply_id: str) -> dict:
    return {"client_capture_id": reply_id, "text": text, "device_time": now(),
            "question_types": list(LEGACY_QUESTION_TYPES)}


def purchase_facts(cur, user_id: str, request: dict, move: dict) -> tuple[dict, list[dict], list[dict]]:
    """Catat's facts with what the question already decided: an expense, this account's, of at most what is left."""
    facts, accounts, aliases = capture_facts(cur, user_id, request)
    if not facts["phrase"] or facts["amount_issue"] not in (None, "missing"):
        raise api_error(422, ErrorCode.SET_ASIDE_ANSWER_UNCLEAR)
    if facts["amount"] and facts["amount"] > int(move["remaining"]) + NEAR_AMOUNT:
        raise api_error(422, ErrorCode.SET_ASIDE_AMOUNT_TOO_LARGE)
    facts.update(kind=PURCHASE_KIND, kind_guess=PURCHASE_KIND, movement_form=None,
                 amount=facts["amount"] or int(move["remaining"]))
    return facts, accounts, aliases


def bought_at(facts: dict, move: dict) -> dict:
    """The move's own time, unless the owner named a day ("kemarin", "tgl 3")."""
    if facts["time"]["day"] or facts["time"]["explicit_date"]:
        return resolved_time({"facts": facts, "owner": {}, "client": {"question_types": list(LEGACY_QUESTION_TYPES)}})
    return {"date": move["moved_at"].isoformat(), "basis": None, "evidence": None}


def prepare(event_id: str, user_id: str, answer: dict, request: dict | None) -> dict:
    """Validate before any model call; a repeated answer returns its stored outcome at once."""
    with db_conn() as conn:
        with conn.cursor() as cur:
            event = locked_event(cur, user_id, event_id)
            move = locked_move(cur, user_id, event_id)
            if reply := stored_reply(move, answer):
                replay = {**outcome(cur, user_id, event, reply), **null_token()}
                conn.commit()
                return {"replay": replay}
            checked_move(cur, user_id, event_id, move, answer)
            reading = None
            if request:
                facts, accounts, aliases = purchase_facts(cur, user_id, request, move)
                reading = model_request(cur, user_id, request, facts, accounts, aliases)
        conn.commit()
    return {"reading": reading}


# --- Recording --------------------------------------------------------------------------------------


def record_words(cur, user_id: str, move: dict, request: dict, reading: ModelReading, recorder: ActionRecorder) -> dict:
    """Record the typed purchase as Catat would, and keep what undo needs to take back beyond the row."""
    facts, _, _ = purchase_facts(cur, user_id, request, move)
    memory = memory_state(cur, user_id, facts)
    key = capture_key(facts)
    model = reading.model or {}
    draft = {"facts": facts, "memory": memory, "owner": {}, "client": {"question_types": request["question_types"]},
             "model": reading.model if needs_classification(facts, memory) else None, "model_time": None,
             "tags": model.get("tags") or [],
             "item": decide_item_group(known_item_group(cur, user_id, key), key, model.get("item_group"))}
    plan = {"kind": PURCHASE_KIND, "amount": facts["amount"], "accounts": {"source": str(move["credit_account_id"])},
            "time": bought_at(facts, move), "classification": classification_for(cur, user_id, draft, PURCHASE_KIND)}
    capture = {"id": str(uuid4()), "client_capture_id": request["client_capture_id"], "text": request["text"],
               "answers": [], "draft": draft, "classifier": "memory" if memory["hit"] else reading.classifier}
    purchase_id = record_row(cur, user_id, draft, plan, key=f"set-aside:{move['question_id']}")
    if plan["classification"]:
        if key:
            recorder.capture_memory({key})
        draft["learned"] = learn(cur, user_id, capture, draft, plan, {"transaction_ids": [purchase_id]},
                                 remembers_account=False)
        draft["item_stored"] = remember_item_group(cur, user_id, key, draft["item"])
    draft["recorded"] = {"kind": PURCHASE_KIND, "accounts": plan["accounts"], "time": plan["time"], "classified_by": None}
    recorded_at = now()
    insert_capture(cur, user_id, capture, {
        "status": "recorded", "question": None, "transaction_id": purchase_id, "movement_id": None,
        "recorded_rows": row_states(cur, user_id, [purchase_id]), "recorded_at": recorded_at,
        # Undone through Tinjau's undo, which also opens the question again.
        "undo_until": recorded_at,
    }, device_time=request["device_time"], model_name=reading.model_name, prompt_version=reading.prompt_version)
    return {"purchase_id": purchase_id, "amount": plan["amount"], "created": True, "capture_id": capture["id"],
            "match_key": key, "item_stored": bool(draft.get("item_stored")), "tags_created": draft["tags_created"]}


def record_earlier(cur, user_id: str, move: dict, chosen: dict) -> dict:
    """The same purchase again: the suggestion gives the name, category and pillar."""
    draft = {"facts": {"description": chosen["label"]}, "owner": {}, "tags": []}
    plan = {"kind": PURCHASE_KIND, "amount": int(move["remaining"]),
            "accounts": {"source": str(move["credit_account_id"])},
            "time": {"date": move["moved_at"].isoformat(), "basis": None, "evidence": None},
            "classification": {"category_id": chosen["category_id"], "kakeibo": chosen["kakeibo"],
                               "merchant": chosen["merchant"], "description": chosen["label"], "by": "owner"}}
    purchase_id = record_row(cur, user_id, draft, plan, key=f"set-aside:{move['question_id']}")
    after = snapshot_rows(cur, user_id, [purchase_id])[purchase_id]
    insert_feedback(cur, user_id, kind="capture", before=None, after=after, key={}, answer=None)
    return {"purchase_id": purchase_id, "amount": plan["amount"], "created": True}


def chosen_suggestion(cur, user_id: str, move: dict, suggestion_id: str) -> dict:
    """What was offered under this id, if it is still true; offers are named after their content."""
    history = purchase_history(cur, user_id, str(move["credit_account_id"]), move["moved_at"])
    offered = all_suggestions(move, history, account_language(cur, user_id)[0])
    chosen = next((item for item in offered if item["id"] == suggestion_id), None)
    if chosen is None:
        raise api_error(422, ErrorCode.UNKNOWN_SUGGESTION)
    return chosen


def apply(event_id: str, user_id: str, answer: dict, request: dict | None, reading: ModelReading) -> dict:
    with db_conn() as conn:
        with conn.cursor() as cur:
            event = locked_event(cur, user_id, event_id)
            move = locked_move(cur, user_id, event_id)
            if reply := stored_reply(move, answer):
                response = {**outcome(cur, user_id, event, reply), **null_token()}
                conn.commit()
                return response
            checked_move(cur, user_id, event_id, move, answer)
            recorder = ActionRecorder(cur, user_id, "set_aside_answer")
            chosen = None if request else chosen_suggestion(cur, user_id, move, answer["suggestion_id"])
            if request:
                given = record_words(cur, user_id, move, request, reading, recorder)
            elif chosen["kind"] == NOT_PURCHASE:
                given = {"purchase_id": None, "created": False}
            elif chosen["kind"] == "typed":
                given = {"purchase_id": chosen["purchase_id"], "amount": chosen["amount"], "created": False}
            else:
                given = record_earlier(cur, user_id, move, chosen)
            if given["purchase_id"]:
                link_purchase(cur, user_id, move, given["purchase_id"], given["amount"], linked_by="answer")
            reply = {**{field: answer[field] for field in ("reply_id", "question_id", "suggestion_id", "text")},
                     "purchase_id": given["purchase_id"]}
            cur.execute(
                """UPDATE set_aside_moves SET question_id = gen_random_uuid(), replies = replies || %s,
                       dismissed_at = CASE WHEN %s THEN NOW() ELSE dismissed_at END
                   WHERE user_id = %s AND transaction_id = %s""",
                (Jsonb([reply]), given["purchase_id"] is None, user_id, move["transaction_id"]),
            )
            # What is left may be a purchase the owner typed already.
            match_purchases(cur, user_id, [str(move["credit_account_id"])])
            undo = recorder.finish(
                created_transaction_ids=[given["purchase_id"]] if given["created"] else [],
                extra={"set_aside": {"move_id": str(move["transaction_id"]), "reply_id": answer["reply_id"], **given}},
            )
            response = {**outcome(cur, user_id, event, reply), **undo}
        conn.commit()
    if given["created"]:
        request_plan_linking(user_id)
    # Reason codes only: what was bought and for how much is personal data.
    logger.info("Set-aside answer applied kind=%s classifier=%s", "text" if request else chosen["kind"],
                reading.classifier or "none")
    return response


async def answer_set_aside(event_id: str, user_id: str, raw_answer: dict, provider) -> dict:
    from app.services.notification_processing import database_operation

    answer = validate_answer_body(raw_answer)
    request = typed_request(answer["text"], answer["reply_id"]) if answer["text"] is not None else None
    prepared = await database_operation(prepare, event_id, user_id, answer, request)
    if "replay" in prepared:
        return prepared["replay"]
    reading = await read_with_model(provider, request, prepared["reading"]) if request else ModelReading()
    return await database_operation(partial(apply, event_id, user_id, answer, request, reading))


# --- Undo -------------------------------------------------------------------------------------------


def restore_answer(cur, user_id: str, record: dict) -> None:
    """Open the question again. A purchase the answer recorded is already deleted, and its link with it."""
    cur.execute("SELECT credit_account_id FROM set_aside_moves WHERE user_id = %s AND transaction_id = %s",
                (user_id, record["move_id"]))
    move = cur.fetchone()
    if record.get("capture_id"):
        cur.execute(
            """UPDATE text_captures SET status = 'undone', undone_at = %s, transaction_id = NULL, updated_at = NOW()
               WHERE user_id = %s AND id = %s""",
            (now(), user_id, record["capture_id"]),
        )
        if record.get("item_stored"):
            forget_item_group(cur, user_id, record["match_key"], record["capture_id"])
        if record.get("tags_created"):
            cur.execute(
                """DELETE FROM tags tag WHERE tag.user_id = %s AND tag.id = ANY(%s::uuid[])
                   AND NOT EXISTS (SELECT 1 FROM transaction_tags link WHERE link.tag_id = tag.id)""",
                (user_id, record["tags_created"]),
            )
    if not move:
        # The move itself was deleted since; there is no question left to open.
        return
    credit_id = str(move["credit_account_id"])
    lock_account(cur, user_id, credit_id)
    if record["purchase_id"] and not record["created"]:
        cur.execute("DELETE FROM set_aside_purchases WHERE user_id = %s AND move_id = %s AND purchase_id = %s",
                    (user_id, record["move_id"], record["purchase_id"]))
    cur.execute(
        """UPDATE set_aside_moves SET question_id = gen_random_uuid(),
               dismissed_at = CASE WHEN %s THEN NULL ELSE dismissed_at END,
               replies = (SELECT COALESCE(jsonb_agg(CASE WHEN item ->> 'reply_id' = %s
                                                         THEN item || '{"undone": true}'::jsonb ELSE item END ORDER BY position), '[]'::jsonb)
                          FROM jsonb_array_elements(replies) WITH ORDINALITY AS entry(item, position))
           WHERE user_id = %s AND transaction_id = %s""",
        (record["purchase_id"] is None, record["reply_id"], user_id, record["move_id"]),
    )
    match_purchases(cur, user_id, [credit_id])
