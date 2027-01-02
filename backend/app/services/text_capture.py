"""Transactions the owner types as one short sentence: submit, answer, record, learn and undo (design D1–D8).

Deterministic code owns the amount, date, kind and accounts; owner memory, then the model, propose the
classification; anything still uncertain becomes exactly one question at a time (`capture_resolution`).
"""

from __future__ import annotations

import json
import logging
import unicodedata
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from uuid import uuid4

from fastapi import HTTPException
from psycopg.types.json import Jsonb

from app.core.config import settings
from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.services.capture_normalization import (
    InvalidCaptureNormalization, validate_capture_normalization, validate_capture_time,
)
from app.services.capture_parsing import WORD_PATTERN, fold, parse_amount_answer
from app.services.capture_resolution import (
    KIND_ROLES, KINDS, LEGACY_QUESTION_TYPES, QUESTION_TYPES, capture_facts, capture_key, default_pillar, evaluate,
    liquid_leaves, memory_state, model_context, model_unavailable, needs_classification, needs_model, owner_accounts,
    processing_settings, reportable_categories, resolved_amount, resolved_kind, resolved_time,
)
from app.i18n import account_language, t
from app.services.capture_time import moment_label, parse_time_answer
from app.services.item_learning import decide_item_group, forget_item_group, known_item_group, remember_item_group
from app.services.kakeibo import PILLARS
from app.services.prompt_language import CAPTURE_NORMALIZATION, select_prompt
from app.services.plan_occurrences import request_plan_linking
from app.services.reimbursement_links import auto_link_exact_reimbursement
from app.services.ledger_mutations import (
    create_bilateral_movement, delete_movement_rows, delete_transaction_rows, ensure_generic_movement_accounts,
    lock_owned_accounts,
)
from app.services.merchant_memory import (
    count_memory_hit, insert_feedback, memory_row, restore_memory, snapshot_rows, upsert_memory,
)
from app.services.movement_linkage import ensure_internal_movement_categories, movement_name
from app.services.provenance import capture_provenance, normalize_merchant
from app.services.tags import row_tags_sql
from app.services.transaction_text import text_fields

logger = logging.getLogger(__name__)

TEXT_MAX_LENGTH = 200
ANSWER_TEXT_MAX_LENGTH = 50
DEVICE_CLOCK_SKEW = timedelta(minutes=10)
UNDO_WINDOW = timedelta(seconds=10)
UNDO_GRACE = timedelta(seconds=5)
CAPTURE_RATE_LIMIT = 30
CAPTURE_RATE_WINDOW = 60
MOVEMENT_DESCRIPTIONS = {"withdraw": "notes.cash_withdrawal", "deposit": "notes.cash_deposit"}
# Answers to these questions are the owner's teaching; an amount answer is not a classification.
TEACHING_ANSWERS = frozenset({"kind", "account", "category"})
SNAPSHOT_COLUMNS = (
    "id, type, amount, account_id, date, category_id, kakeibo_type, name, merchant, offset_category_id, "
    "movement_id, review_status, classified_by, owner_edited_at, updated_at"
)


def now() -> datetime:
    return datetime.now(timezone.utc)


def jsonable(value):
    return json.loads(json.dumps(value, default=str))


# --- Request boundary ---------------------------------------------------------------------------


def clean_text(value: str, limit: int, code: str) -> str:
    text = unicodedata.normalize("NFKC", value).strip()
    if not 1 <= len(text) <= limit or any(unicodedata.category(char).startswith("C") for char in text):
        raise api_error(422, code)
    return text


def validate_text_request(raw: dict) -> dict:
    device_time = raw["device_time"]
    if device_time.tzinfo is None or device_time > now() + DEVICE_CLOCK_SKEW:
        raise api_error(422, ErrorCode.INVALID_DEVICE_TIME)
    declared = raw.get("question_types")
    if declared is not None and not set(declared) <= set(QUESTION_TYPES):
        raise api_error(422, ErrorCode.INVALID_QUESTION_TYPES)
    return {
        "client_capture_id": str(raw["client_capture_id"]),
        "text": clean_text(raw["text"], TEXT_MAX_LENGTH, "invalid_capture_text"),
        "device_time": device_time,
        # A client that does not say otherwise is an older phone that answers only the original four types.
        "question_types": sorted(set(declared)) if declared is not None else list(LEGACY_QUESTION_TYPES),
    }


# --- Recording, learning and undo -----------------------------------------------------------------


def row_states(cur, user_id: str, transaction_ids: list[str], *, lock: bool = False) -> list[dict]:
    cur.execute(
        f"""SELECT {SNAPSHOT_COLUMNS} FROM transactions
            WHERE user_id = %s AND id = ANY(%s::uuid[]) ORDER BY id {'FOR UPDATE' if lock else ''}""",
        (user_id, transaction_ids),
    )
    return jsonable(cur.fetchall())


def classified_by(draft: dict, classification: dict | None) -> str:
    owner = draft["owner"]
    if owner.get("kind") or (classification and classification["by"] == "owner"):
        return "owner"
    if classification is None or classification["by"] == "memory":
        return "rule"
    return "ai"


def record_plan(cur, user_id: str, capture_id: str, draft: dict, plan: dict) -> dict:
    """Write the ledger rows of a complete capture (D5); returns the row ids and the movement id."""
    key = f"capture:{capture_id}"
    if plan["kind"] == "movement":
        facts, moment = draft["facts"], plan["time"]
        tx_date = datetime.fromisoformat(moment["date"])
        by = classified_by(draft, plan["classification"])
        source_id, target_id = plan["accounts"]["source"], plan["accounts"]["target"]
        locked = lock_owned_accounts(cur, user_id, [source_id, target_id])
        ensure_generic_movement_accounts(locked[source_id], locked[target_id])
        expense_category_id, income_category_id = ensure_internal_movement_categories(cur, user_id)
        form_name = MOVEMENT_DESCRIPTIONS.get(facts["movement_form"])
        leg_name = t(account_language(cur, user_id)[0], form_name) if form_name else movement_name(cur, user_id, target_id)
        # A typed movement describes money already moved, so it is recorded even past the ledger balance.
        result = create_bilateral_movement(
            cur, user_id=user_id, source_id=source_id, target_id=target_id, amount=plan["amount"], name=leg_name,
            tx_date=tx_date, expense_category_id=expense_category_id, income_category_id=income_category_id,
            source_account=locked[source_id], target_account=locked[target_id], idempotency_key=key,
            allow_negative=True, provenance=capture_provenance(by),
        )
        legs = [result["expense_transaction_id"], result["income_transaction_id"]]
        cur.execute(
            "UPDATE transactions SET time_basis = %s, time_evidence = %s WHERE user_id = %s AND id = ANY(%s::uuid[])",
            (moment["basis"], moment["evidence"], user_id, legs),
        )
        return {"transaction_ids": legs, "movement_id": result["movement_id"]}
    return {"transaction_ids": [record_row(cur, user_id, draft, plan, key=key)], "movement_id": None}


def record_row(cur, user_id: str, draft: dict, plan: dict, *, key: str) -> str:
    """Write one expense or income from typed text; without a classification it waits in Tinjau for a category."""
    facts, moment = draft["facts"], plan["time"]
    account_id = plan["accounts"][KIND_ROLES[plan["kind"]][0]]
    lock_owned_accounts(cur, user_id, [account_id])
    classification = plan["classification"] or {}
    category_id = classification.get("category_id")
    category = reportable_categories(cur, user_id, plan["kind"])[category_id] if category_id else None
    kakeibo = None
    if plan["kind"] == "expense" and category:
        kakeibo = classification.get("kakeibo") or default_pillar("expense", category)
    offset = classification.get("offset_category_id") if category and category["offsets_spending"] else None
    merchant = normalize_merchant((classification.get("merchant") or "")[:120])
    name = (classification.get("description") or facts["description"] or category["name"])[:160]
    provenance = capture_provenance(classified_by(draft, plan["classification"]), classification.get("confidence"))
    if category is None:
        provenance = replace(provenance, review_status="needs_review")
    cur.execute(
        """INSERT INTO transactions (
               user_id, account_id, category_id, type, amount, name, date, kakeibo_type, idempotency_key,
               merchant, offset_category_id, source, review_status, classified_by, classification_confidence,
               time_basis, time_evidence)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           RETURNING id""",
        (user_id, account_id, category_id, plan["kind"], plan["amount"], name, datetime.fromisoformat(moment["date"]),
         kakeibo, key, merchant, offset, *provenance.columns(), moment["basis"], moment["evidence"]),
    )
    transaction_id = str(cur.fetchone()["id"])
    if plan["kind"] == "income" and offset is None:
        auto_link_exact_reimbursement(cur, user_id, transaction_id)
    draft["tags_created"] = attach_capture_tags(cur, user_id, transaction_id, draft.get("tags") or [])
    return transaction_id


def attach_capture_tags(cur, user_id: str, transaction_id: str, tags: list[dict]) -> list[str]:
    """Attach the capture's checked tags, creating a new one the owner named; returns the IDs it created.

    An existing tag archived or merged since the model read it is skipped rather than failing the capture.
    """
    from app.services.tags import TAG_LIMIT, clean_tag_name, set_transaction_tags, upsert_tag

    tag_ids: list[str] = []
    created: list[str] = []
    for tag in tags[:TAG_LIMIT]:
        if tag.get("tag_id"):
            cur.execute("SELECT id FROM tags WHERE user_id = %s AND id = %s AND archived_at IS NULL",
                        (user_id, tag["tag_id"]))
            if cur.fetchone():
                tag_ids.append(tag["tag_id"])
            continue
        display, normalized = clean_tag_name(tag["name"])
        cur.execute("SELECT id FROM tags WHERE user_id = %s AND name_normalized = %s", (user_id, normalized))
        existed = cur.fetchone()
        tag_id = upsert_tag(cur, user_id, display, normalized)
        if not existed:
            created.append(tag_id)
        tag_ids.append(tag_id)
    if tag_ids:
        set_transaction_tags(cur, user_id, transaction_id, sorted(set(tag_ids)))
    return created


def merchant_named(merchant: str | None, text: str) -> bool:
    words = [word.casefold() for word in WORD_PATTERN.findall(merchant or "")]
    folded = set(WORD_PATTERN.findall(fold(text)))
    return bool(words) and all(word in folded for word in words)


def learn(cur, user_id: str, capture: dict, draft: dict, plan: dict, recorded: dict, *,
          remembers_account: bool = True) -> dict | None:
    """One `capture` feedback row, and memory for expense and income (D5); returns what undo must restore.

    `remembers_account` is off when the account was given by the question: it says nothing about where the
    owner usually pays for this.
    """
    transaction_id = recorded["transaction_ids"][0]
    after = snapshot_rows(cur, user_id, [transaction_id])[transaction_id]
    match_key = capture_key(draft["facts"])
    insert_feedback(cur, user_id, kind="capture", before=None, after=after, key={"match_key": match_key},
                    answer={"text": capture["text"]})
    classification = plan["classification"]
    if plan["kind"] == "movement" or not match_key:
        return None
    answered = {item["type"] for item in capture["answers"]}
    taught = (bool(answered & TEACHING_ANSWERS) or classification["by"] in {"owner", "memory"}
              or merchant_named(after.get("merchant"), capture["text"]))
    before = memory_row(cur, user_id, match_key)
    if classification["by"] == "memory":
        count_memory_hit(cur, user_id, draft["memory"]["hit"]["memory_id"])
    upsert_memory(cur, user_id, match_key, {
        "merchant": after.get("merchant"), "name": after.get("name"), "category_id": str(after["category_id"]),
        "kakeibo_type": after.get("effective_kakeibo"),
        "offset_category_id": str(after["offset_category_id"]) if after.get("offset_category_id") else None,
        "account_id": str(after["account_id"]) if remembers_account else None,
    }, "owner" if taught else "ai")
    written = memory_row(cur, user_id, match_key)
    return {"match_key": match_key, "before": before, "after_updated_at": written["updated_at"] if written else None}


def advance(cur, user_id: str, capture: dict) -> dict:
    """Ask the next question or record the capture; returns the columns to store."""
    draft = capture["draft"]
    next_question, plan = evaluate(cur, user_id, draft)
    if next_question:
        return {"status": "needs_detail", "question": next_question}
    recorded = record_plan(cur, user_id, capture["id"], draft, plan)
    draft["learned"] = learn(cur, user_id, capture, draft, plan, recorded)
    if plan["kind"] != "movement":
        draft["item_stored"] = remember_item_group(cur, user_id, capture_key(draft["facts"]), draft.get("item"))
    draft["recorded"] = {"kind": plan["kind"], "accounts": plan["accounts"], "time": plan["time"],
                         "classified_by": classified_by(draft, plan["classification"])}
    recorded_at = now()
    return {
        "status": "recorded", "question": None, "transaction_id": recorded["transaction_ids"][0],
        "movement_id": recorded["movement_id"],
        "recorded_rows": row_states(cur, user_id, recorded["transaction_ids"]),
        "recorded_at": recorded_at, "undo_until": recorded_at + UNDO_WINDOW,
    }


# --- Storage and views -------------------------------------------------------------------------


def lock_client_capture(cur, user_id: str, client_capture_id: str) -> dict | None:
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"capture:{user_id}:{client_capture_id}",))
    cur.execute("SELECT * FROM text_captures WHERE user_id = %s AND client_capture_id = %s",
                (user_id, client_capture_id))
    return cur.fetchone()


def locked_capture(cur, user_id: str, capture_id: str) -> dict:
    cur.execute("SELECT * FROM text_captures WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, capture_id))
    capture = cur.fetchone()
    if not capture:
        raise api_error(404, ErrorCode.CAPTURE_NOT_FOUND)
    return capture


def replayed(existing: dict, request: dict) -> dict:
    if existing["text"] != request["text"]:
        raise api_error(409, ErrorCode.CAPTURE_ID_CONFLICT)
    return existing


def transaction_view(cur, user_id: str, capture: dict) -> tuple[dict | None, dict | None]:
    ids = [row["id"] for row in capture["recorded_rows"] or []]
    if capture["status"] != "recorded" or not ids:
        return None, None
    cur.execute(
        f"""SELECT t.id, t.type, t.amount, t.date, t.account_id, a.name AS account_name, p.name AS parent_name,
                  t.merchant, t.name, t.note, t.category_id, c.name AS category_name,
                  CASE WHEN t.movement_id IS NOT NULL THEN t.kakeibo_type
                       WHEN t.type = 'expense' THEN COALESCE(t.kakeibo_type, c.kakeibo_type) END AS kakeibo,
                  t.offset_category_id, t.source, t.review_status, t.classified_by, t.movement_id, t.movement_role,
                  t.time_basis, t.time_evidence, {row_tags_sql("t")} AS tags
           FROM transactions t
           JOIN accounts a ON a.id = t.account_id AND a.user_id = t.user_id
           LEFT JOIN accounts p ON p.id = a.parent_id AND p.user_id = a.user_id
           LEFT JOIN categories c ON c.id = t.category_id AND c.user_id = t.user_id
           WHERE t.user_id = %s AND t.id = ANY(%s::uuid[])""",
        (user_id, ids),
    )
    rows = {str(row["id"]): row for row in cur.fetchall()}

    def view(row: dict) -> dict:
        label = f"{row['parent_name']} · {row['account_name']}" if row["parent_name"] else row["account_name"]
        return {
            "id": str(row["id"]), "type": row["type"], "amount": int(row["amount"]), "date": row["date"].isoformat(),
            "account_id": str(row["account_id"]), "account_name": label, "merchant": row["merchant"],
            **text_fields(row), "category_id": str(row["category_id"]) if row["category_id"] else None,
            "category_name": row["category_name"], "kakeibo": row["kakeibo"],
            "offset_category_id": str(row["offset_category_id"]) if row["offset_category_id"] else None,
            "source": row["source"], "review_status": row["review_status"], "classified_by": row["classified_by"],
            "time_basis": row["time_basis"], "time_evidence": row["time_evidence"],
            "tags": row["tags"],
        }

    # The capture's transaction is the expense or income row, or the outbound leg of a movement.
    first = rows.get(str(capture["transaction_id"]))
    if first is None:
        return None, None
    movement = None
    if capture["movement_id"]:
        legs = {row["movement_role"]: row for row in rows.values()}
        outbound, inbound = legs.get("outbound"), legs.get("inbound")
        if outbound and inbound:
            movement = {"id": str(capture["movement_id"]), "source": view(outbound), "target": view(inbound)}
    return view(first), movement


def time_summary(draft: dict, device_time: datetime, language: str) -> dict:
    """The capture's moment as the summary shows it, so the owner notices a wrong reading at once."""
    moment = (draft.get("recorded") or {}).get("time") or resolved_time(draft)
    if moment is None:
        return {"date": None, "time_basis": None, "time_evidence": None, "time_label": None}
    label = moment_label(language, datetime.fromisoformat(moment["date"]), device_time, settings.tz)
    return {"date": moment["date"], "time_basis": moment["basis"], "time_evidence": moment["evidence"],
            "time_label": label}


def capture_view(cur, user_id: str, capture: dict) -> dict:
    draft = capture["draft"]
    facts = draft["facts"]
    transaction, movement = transaction_view(cur, user_id, capture)

    def stamp(value):
        return value.isoformat() if value else None

    return {
        "id": str(capture["id"]), "client_capture_id": str(capture["client_capture_id"]),
        "status": capture["status"], "text": capture["text"], "question": capture["question"],
        "summary": {"type": draft.get("recorded", {}).get("kind") or resolved_kind(draft),
                    "amount": resolved_amount(draft), **time_summary(draft, capture["device_time"], account_language(cur, user_id)[0]),
                    "description": facts["description"] or None},
        "transaction": transaction, "movement": movement,
        "created_at": stamp(capture["created_at"]), "recorded_at": stamp(capture["recorded_at"]),
        "undo_until": stamp(capture["undo_until"]), "undone_at": stamp(capture["undone_at"]),
    }


def log_capture(action: str, capture: dict) -> None:
    # Ids, status and reason codes only: the text and amounts are the owner's personal data.
    question_type = (capture.get("question") or {}).get("type")
    logger.info("Text capture %s id=%s status=%s classifier=%s question=%s", action, capture["id"],
                capture["status"], capture.get("classifier") or "none", question_type or "none")


# --- Operations --------------------------------------------------------------------------------


def prepare_capture(user_id: str, request: dict) -> dict:
    """Validate and read before any model call; a resend returns its capture at once."""
    with db_conn() as conn:
        with conn.cursor() as cur:
            existing = lock_client_capture(cur, user_id, request["client_capture_id"])
            if existing:
                view = capture_view(cur, user_id, replayed(existing, request))
                conn.commit()
                return {"existing": view}
            facts, accounts, aliases = capture_facts(cur, user_id, request)
            prepared = model_request(cur, user_id, request, facts, accounts, aliases)
        conn.commit()
    return prepared


def model_request(cur, user_id: str, request: dict, facts: dict, accounts: list[dict], aliases: list[dict]) -> dict:
    """What the model needs to read the text, or `needs_model` false when owner memory already knows it."""
    from app.services.merchant_memory import owner_identity
    from app.services.notification_context import sanitize_with_spans

    memory = memory_state(cur, user_id, facts)
    needed = needs_model(facts, memory, request["text"])
    context = None
    redacted_spans: list[str] = []
    if needed:
        group_known = known_item_group(cur, user_id, capture_key(facts)) is not None
        context = model_context(cur, user_id, request, facts, memory, accounts, aliases, group_known=group_known)
        redacted_spans = sanitize_with_spans(request["text"], owner_identity(cur, user_id))[1]
    prompt = select_prompt(CAPTURE_NORMALIZATION, account_language(cur, user_id)[0]) if needed else None
    return {
        "context": context, "needs_model": needed, "time_facts": facts["time"], "prompt": prompt,
        "redacted_spans": redacted_spans,
    }


def insert_capture(cur, user_id: str, capture: dict, columns: dict, *, device_time: datetime,
                   model_name: str | None, prompt_version: str | None) -> dict:
    cur.execute(
        """INSERT INTO text_captures (
               id, user_id, client_capture_id, text, device_time, status, match_key, draft, question,
               transaction_id, movement_id, recorded_rows, recorded_at, undo_until, classifier, model,
               prompt_version, model_calls)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
           RETURNING *""",
        (capture["id"], user_id, capture["client_capture_id"], capture["text"], device_time,
         columns["status"], capture_key(capture["draft"]["facts"]), Jsonb(jsonable(capture["draft"])),
         Jsonb(columns["question"]) if columns["question"] else None, columns.get("transaction_id"),
         columns.get("movement_id"), Jsonb(columns["recorded_rows"]) if columns.get("recorded_rows") else None,
         columns.get("recorded_at"), columns.get("undo_until"), capture["classifier"], model_name,
         prompt_version if model_name else None, 1 if model_name else 0),
    )
    return cur.fetchone()


def store_capture(user_id: str, request: dict, model: dict | None, classifier: str | None,
                  model_name: str | None, model_time: dict | None = None, *, prompt_version: str | None) -> dict:
    with db_conn() as conn:
        with conn.cursor() as cur:
            existing = lock_client_capture(cur, user_id, request["client_capture_id"])
            if existing:
                view = capture_view(cur, user_id, replayed(existing, request))
                conn.commit()
                return view
            facts, _, _ = capture_facts(cur, user_id, request)
            memory = memory_state(cur, user_id, facts)
            # Tags and the item group are kept even when the classification is not needed: the model was asked
            # for them too.
            model_tags = (model or {}).get("tags") or []
            key = capture_key(facts)
            item = decide_item_group(known_item_group(cur, user_id, key), key, (model or {}).get("item_group"))
            if not needs_classification(facts, memory):
                model = None
            if memory["hit"]:
                classifier = "memory"
            capture = {
                "id": str(uuid4()), "client_capture_id": request["client_capture_id"], "text": request["text"],
                "answers": [], "classifier": classifier,
                "draft": {"facts": facts, "memory": memory, "model": model, "model_time": model_time, "owner": {},
                          "client": {"question_types": request["question_types"]}, "tags": model_tags,
                          "item": item},
            }
            columns = advance(cur, user_id, capture)
            stored = insert_capture(cur, user_id, capture, columns, device_time=request["device_time"],
                                    model_name=model_name, prompt_version=prompt_version)
            view = capture_view(cur, user_id, stored)
        conn.commit()
    log_capture("submitted", stored)
    request_plan_linking(user_id)
    return view


@dataclass(frozen=True)
class ModelReading:
    """The model's checked reading of a text, or why there is none."""

    model: dict | None = None
    classifier: str | None = None
    model_name: str | None = None
    model_time: dict | None = None
    prompt_version: str | None = None


async def read_with_model(provider, request: dict, prepared: dict) -> ModelReading:
    """Ask the model once when owner memory does not know the text; a failure only leaves the reading empty."""
    from app.services.openai_notification_provider import ProviderError

    if not prepared["needs_model"]:
        return ModelReading()
    classifier = model_unavailable(provider)
    if classifier is None and prepared["context"] is None:
        classifier = "incomplete_context"
    if classifier is not None:
        return ModelReading(classifier=classifier, prompt_version=prepared["prompt"].version)
    model, model_time = None, None
    model_name = getattr(provider, "model", None) or "unknown"
    try:
        result = await provider.normalize_capture(prepared["context"], prompt=prepared["prompt"])
        model = validate_capture_normalization(
            result, prepared["context"], output_language=prepared["prompt"].language,
            raw_text=request["text"], redacted_spans=prepared.get("redacted_spans") or (),
        )
        classifier = "ok"
        model_time, time_outcome = validate_capture_time(
            result.time, text=request["text"], time_facts=prepared["time_facts"],
            device_time=request["device_time"], tz=settings.tz,
            threshold=processing_settings().capture_confidence_threshold,
        )
        if prepared["time_facts"]["status"] == "unresolved":
            logger.info("Text capture model time outcome=%s", time_outcome)
    except ProviderError as exc:
        classifier = exc.code
    except InvalidCaptureNormalization:
        classifier = "invalid_normalization"
    return ModelReading(model, classifier, model_name, model_time, prepared["prompt"].version)


async def submit_capture(user_id: str, raw: dict, provider) -> dict:
    from app.services.notification_processing import database_operation

    request = validate_text_request(raw)
    prepared = await database_operation(prepare_capture, user_id, request)
    if "existing" in prepared:
        return prepared["existing"]
    reading = await read_with_model(provider, request, prepared)
    return await database_operation(
        partial(store_capture, prompt_version=reading.prompt_version), user_id, request, reading.model,
        reading.classifier, reading.model_name, reading.model_time,
    )


def get_capture(user_id: str, capture_id: str) -> dict:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM text_captures WHERE user_id = %s AND id = %s", (user_id, capture_id))
            capture = cur.fetchone()
            if not capture:
                raise api_error(404, ErrorCode.CAPTURE_NOT_FOUND)
            return capture_view(cur, user_id, capture)


def invalid_answer() -> HTTPException:
    return api_error(422, ErrorCode.INVALID_CAPTURE_ANSWER)


def answer_value(cur, user_id: str, capture: dict, current: dict, answer: dict) -> dict:
    """The owner's checked answer to the open question, as the value stored in the draft."""
    kind = current["type"]
    given = {name for name in ("option_id", "text", "account_id", "category_id", "kakeibo") if answer[name] is not None}
    option = next((item for item in current["options"] if item["id"] == answer["option_id"]), None)
    if kind == "amount":
        if given != {"text"}:
            raise invalid_answer()
        amount = parse_amount_answer(clean_text(answer["text"], ANSWER_TEXT_MAX_LENGTH, "invalid_capture_answer"))
        if amount is None:
            raise invalid_answer()
        return {"amount": amount}
    if kind == "kind":
        if given != {"option_id"} or answer["option_id"] not in KINDS:
            raise invalid_answer()
        return {"kind": answer["option_id"]}
    if kind == "time":
        return time_answer(capture, answer, given, option)
    if kind == "account":
        if given == {"option_id"} and option:
            return {"account_id": option["id"]}
        leaves = liquid_leaves(owner_accounts(cur, user_id))
        recorded = capture["draft"]["owner"].get("accounts", {})
        other = next((value for role, value in recorded.items() if role != current["role"]), None)
        if given != {"account_id"} or answer["account_id"] not in leaves or answer["account_id"] == other:
            raise invalid_answer()
        return {"account_id": answer["account_id"]}
    draft_kind = resolved_kind(capture["draft"])
    if given == {"option_id"} and option:
        return {"category_id": option["category_id"], "kakeibo": option["kakeibo"]}
    categories = reportable_categories(cur, user_id, draft_kind)
    if not {"category_id"} <= given <= {"category_id", "kakeibo"} or answer["category_id"] not in categories:
        raise invalid_answer()
    if answer["kakeibo"] is not None and (draft_kind != "expense" or answer["kakeibo"] not in PILLARS):
        raise invalid_answer()
    category = categories[answer["category_id"]]
    return {"category_id": answer["category_id"],
            "kakeibo": answer["kakeibo"] or default_pillar(draft_kind, category)}


def time_answer(capture: dict, answer: dict, given: set, option: dict | None) -> dict:
    """A chip's moment, or a typed answer read by the same parser together with the open phrase."""
    device_time = capture["device_time"]
    if given == {"option_id"} and option:
        return {"date": option["date"]}
    if given != {"text"}:
        raise invalid_answer()
    text = clean_text(answer["text"], ANSWER_TEXT_MAX_LENGTH, "invalid_capture_answer")
    evidence = capture["draft"]["facts"]["time"]["evidence"]
    moment = parse_time_answer(fold(text), evidence and fold(evidence), device_time, settings.tz)
    if moment is None or moment > device_time:
        raise invalid_answer()
    return {"date": moment.isoformat()}


def apply_answer_value(draft: dict, current: dict, value: dict) -> None:
    owner = draft["owner"]
    if current["type"] == "amount":
        owner["amount"] = value["amount"]
    elif current["type"] == "time":
        owner["time"] = {"date": value["date"], "basis": "owner", "evidence": None}
    elif current["type"] == "kind":
        owner["kind"] = value["kind"]
        owner.pop("accounts", None)
        owner.pop("category", None)
    elif current["type"] == "account":
        owner.setdefault("accounts", {})[current["role"]] = value["account_id"]
    else:
        owner["category"] = {"category_id": value["category_id"], "kakeibo": value["kakeibo"],
                             "offset_category_id": None, "merchant": None, "description": None}
        model = draft.get("model")
        if model:
            owner["category"].update(merchant=model["merchant"], description=model["description"])


def answer_capture(user_id: str, capture_id: str, raw: dict) -> dict:
    answer = {
        "question_id": str(raw["question_id"]), "reply_id": str(raw["reply_id"]),
        "option_id": raw.get("option_id"), "text": raw.get("text"),
        "account_id": str(raw["account_id"]) if raw.get("account_id") else None,
        "category_id": str(raw["category_id"]) if raw.get("category_id") else None,
        "kakeibo": raw.get("kakeibo"),
    }
    with db_conn() as conn:
        with conn.cursor() as cur:
            capture = locked_capture(cur, user_id, capture_id)
            previous = next((item for item in capture["answers"] if item["reply_id"] == answer["reply_id"]), None)
            if previous is not None:
                if {key: previous["request"].get(key) for key in answer} != answer:
                    raise api_error(409, ErrorCode.CAPTURE_ANSWER_CONFLICT)
                view = capture_view(cur, user_id, capture)
                conn.commit()
                return view
            current = capture["question"]
            if capture["status"] != "needs_detail" or not current or current["question_id"] != answer["question_id"]:
                raise api_error(409, ErrorCode.STALE_CAPTURE_QUESTION)
            value = answer_value(cur, user_id, capture, current, answer)
            draft = capture["draft"]
            apply_answer_value(draft, current, value)
            capture["answers"] = [*capture["answers"], {
                "reply_id": answer["reply_id"], "question_id": answer["question_id"], "type": current["type"],
                "role": current["role"], "request": answer, "value": value, "answered_at": now().isoformat(),
            }]
            columns = advance(cur, user_id, {**capture, "id": str(capture["id"]), "draft": draft})
            cur.execute(
                """UPDATE text_captures SET status = %s, draft = %s, question = %s, answers = %s,
                       transaction_id = %s, movement_id = %s, recorded_rows = %s, recorded_at = %s, undo_until = %s,
                       updated_at = NOW()
                   WHERE user_id = %s AND id = %s RETURNING *""",
                (columns["status"], Jsonb(jsonable(draft)),
                 Jsonb(columns["question"]) if columns["question"] else None, Jsonb(capture["answers"]),
                 columns.get("transaction_id"), columns.get("movement_id"),
                 Jsonb(columns["recorded_rows"]) if columns.get("recorded_rows") else None,
                 columns.get("recorded_at"), columns.get("undo_until"), user_id, capture_id),
            )
            stored = cur.fetchone()
            view = capture_view(cur, user_id, stored)
        conn.commit()
    log_capture("answered", stored)
    request_plan_linking(user_id)
    return view


def revert_capture_labels(cur, user_id: str, transaction_ids: list[str]) -> None:
    """Append an `undo` row for every live `capture` label of the recorded rows."""
    from app.services.merchant_memory import live_feedback_sql
    from app.services.review_undo import revert_feedback

    cur.execute(
        f"""SELECT f.id FROM classification_feedback f
            WHERE f.user_id = %s AND f.kind = 'capture' AND f.transaction_id = ANY(%s::uuid[])
              AND {live_feedback_sql("f")}""",
        (user_id, transaction_ids),
    )
    revert_feedback(cur, user_id, [str(row["id"]) for row in cur.fetchall()])


def undo_capture(user_id: str, capture_id: str) -> dict:
    """Remove the recorded rows within the undo window, if they are unchanged (D6)."""
    with db_conn() as conn:
        with conn.cursor() as cur:
            capture = locked_capture(cur, user_id, capture_id)
            if capture["status"] == "undone":
                view = capture_view(cur, user_id, capture)
                conn.commit()
                return view
            if capture["status"] != "recorded":
                raise api_error(409, ErrorCode.CAPTURE_NOT_RECORDED)
            if now() > capture["undo_until"] + UNDO_GRACE:
                raise api_error(409, ErrorCode.UNDO_EXPIRED)
            recorded = capture["recorded_rows"] or []
            if row_states(cur, user_id, [row["id"] for row in recorded], lock=True) != recorded:
                raise api_error(409, ErrorCode.CAPTURE_TRANSACTION_CHANGED)
            # The capture's own label stops counting as habit evidence (design D10). The undo row is
            # appended in this transaction, so a failure later leaves the label live with the rows.
            revert_capture_labels(cur, user_id, [row["id"] for row in recorded])
            if capture["movement_id"]:
                delete_movement_rows(cur, user_id, str(capture["movement_id"]))
            else:
                delete_transaction_rows(cur, user_id, recorded[0]["id"])
            restore_memory(cur, user_id, capture["draft"].get("learned"))
            if capture["draft"].get("item_stored"):
                forget_item_group(cur, user_id, capture["match_key"], capture_id)
            # A tag this capture created goes with it, unless another transaction carries it by now.
            created = capture["draft"].get("tags_created") or []
            if created:
                cur.execute(
                    """DELETE FROM tags tag WHERE tag.user_id = %s AND tag.id = ANY(%s::uuid[])
                       AND NOT EXISTS (SELECT 1 FROM transaction_tags link WHERE link.tag_id = tag.id)""",
                    (user_id, created),
                )
            cur.execute(
                """UPDATE text_captures SET status = 'undone', undone_at = %s, transaction_id = NULL, updated_at = NOW()
                   WHERE user_id = %s AND id = %s RETURNING *""",
                (now(), user_id, capture_id),
            )
            stored = cur.fetchone()
            view = capture_view(cur, user_id, stored)
        conn.commit()
    log_capture("undone", stored)
    return view
