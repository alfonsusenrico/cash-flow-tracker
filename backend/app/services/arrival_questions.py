"""The question "Dari mana uang ini?" on an arrival whose source is not certain (learn-arrival-sources D7–D9).

It is a purpose question whose buttons carry an account, so companions from 1.8.0 show and answer it.
"""

from __future__ import annotations

from fastapi import HTTPException
from psycopg.types.json import Jsonb

from app.errors import ErrorCode, api_error
from app.i18n import account_language, format_money, t
from app.services.arrival_sources import ANSWER_FIELD, EXTERNAL, ArrivalSource, source_accounts
from app.services.merchant_memory import insert_feedback, is_movement_category, snapshot_rows, transaction_event_key
from app.services.movement_linkage import ensure_internal_movement_categories, self_transfer_name
from app.services.movement_pairing import await_counterpart, complete_movement
from app.services.review_undo import ActionRecorder

SOURCE_ACCOUNT = "source_account"
NOT_OWN_ACCOUNT = "not_own_account"
SOURCE_KINDS = frozenset({SOURCE_ACCOUNT, NOT_OWN_ACCOUNT})
SOURCE_PROMPT = "questions.purpose.arrival_source"
# What an answer says about a row's classification; "Bukan dari akun saya" says nothing about it.
UNCLASSIFIED = {"merchant": None, "name": None, "category_id": None, "category_name": None,
                "effective_kakeibo": None, "offset_category_id": None}


def owned_accounts(cur, user_id: str) -> list[dict]:
    cur.execute("SELECT id, name, parent_id FROM accounts WHERE user_id = %s", (user_id,))
    return cur.fetchall()


def source_suggestion(kind: str, label: str, account_id: str | None, basis: dict | None = None) -> dict:
    """A suggestion with every field a purpose suggestion has; only the account means something here."""
    return {
        "kind": kind, "label": label[:160], "account_id": account_id, "merchant": None, "notes": None,
        "category_id": None, "category_name": None, "kakeibo": None, "offset_category_id": None,
        "offset_category_name": None, "basis": basis,
    }


def attach_source_question(
    cur, event: dict, facts, context: dict, *, observed: dict, transaction_id: str, origin: ArrivalSource,
) -> dict:
    """Ask which of the owner's accounts the money came from, the learned one first."""
    from app.services.notification_application import account_label
    from app.services.purpose_questions import numbered, open_question

    user_id = str(event["user_id"])
    language, region = account_language(cur, user_id)
    accounts = context["accounts"]
    by_id = {str(row["id"]): row for row in accounts}
    suggestions = []
    for account_id in origin.options:
        learned = account_id == origin.account_id and origin.agreeing > 0
        basis = {"agreeing": origin.agreeing, "support": origin.support} if learned else None
        suggestions.append(source_suggestion(SOURCE_ACCOUNT, account_label(by_id[account_id], accounts), account_id, basis))
    suggestions.append(source_suggestion(NOT_OWN_ACCOUNT, t(language, "questions.purpose.not_own_account"), None))
    params = {"amount": facts.amount, "account": account_label(observed, accounts)}
    return open_question(cur, event, {
        "transaction_id": transaction_id, "direction": facts.direction, "amount": facts.amount,
        "currency": facts.currency, "language": language, "merchant": None,
        "prompt": t(language, SOURCE_PROMPT, **{**params, "amount": format_money(facts.amount, region, "inline")}),
        "prompt_code": SOURCE_PROMPT, "prompt_params": params, "allows_text": False, "suggestions": numbered(suggestions),
    })


def complete_from(cur, user_id: str, transaction_id: str, account_id: str, recorder: ActionRecorder) -> dict | None:
    """Complete the arrival from the chosen account, or None when several rows there could be its other side."""
    _expense_category, income_category = ensure_internal_movement_categories(cur, user_id)
    cur.execute(
        """UPDATE transactions SET category_id = %s, kakeibo_type = NULL, merchant = NULL, offset_category_id = NULL,
                  name = %s, classified_by = 'owner', classification_confidence = NULL, owner_edited_at = NOW(),
                  updated_at = NOW()
           WHERE user_id = %s AND id = %s""",
        (income_category, self_transfer_name(account_language(cur, user_id)[0], "income"), user_id, transaction_id),
    )
    try:
        return complete_movement(cur, user_id, transaction_id, counterpart_account_id=account_id, role="source",
                                 recorder=recorder)
    except HTTPException as error:
        if error.detail["code"] != ErrorCode.COUNTERPART_CANDIDATES:
            raise
        await_counterpart(cur, user_id, transaction_id)
        return None


def apply_source_answer(
    cur, user_id: str, event: dict, question: dict, transaction_id: str, chosen: dict, answer: dict,
) -> tuple[dict, dict]:
    """Apply a tapped source: the updated event and the undo token. Nothing is written when it is refused."""
    event_id = str(event["id"])
    recorder = ActionRecorder(cur, user_id, "purpose_answer")
    recorder.capture([transaction_id], event_ids=[event_id])
    before = snapshot_rows(cur, user_id, [transaction_id])[transaction_id]
    key = transaction_event_key(cur, user_id, transaction_id)
    external = chosen["kind"] == NOT_OWN_ACCOUNT
    completed = None
    if not external:
        if chosen["account_id"] not in source_accounts(cur, user_id, str(before["account_id"])):
            raise api_error(422, ErrorCode.SOURCE_ACCOUNT_UNAVAILABLE)
        completed = complete_from(cur, user_id, transaction_id, chosen["account_id"], recorder)
    after = snapshot_rows(cur, user_id, [transaction_id])[transaction_id]
    insert_feedback(cur, user_id, kind="purpose_answer", before=before,
                    after={**after, **UNCLASSIFIED} if external else after, key={**key, "event_id": event_id},
                    answer=answer)
    outcome = {"question_id": question["question_id"], "reply_id": answer["reply_id"],
               "suggestion_id": answer["suggestion_id"], "review_status": "reviewed" if completed else "needs_review",
               "normalizer": None, "normalizer_prompt_version": None}
    stored = {"purpose_answer": outcome, **({ANSWER_FIELD: EXTERNAL} if external else {})}
    cur.execute(
        """UPDATE notification_events SET active_question = NULL,
               interpretation = COALESCE(interpretation, '{}'::jsonb) || %s, updated_at = NOW()
           WHERE user_id = %s AND id = %s RETURNING *""",
        (Jsonb(stored), user_id, event_id),
    )
    event = cur.fetchone()
    if external and not is_movement_category(before["category_system_key"]):
        ask_what_it_was(cur, event, before, key)
    created = [completed["created_transaction_id"]] if completed else []
    return event, recorder.finish(created_transaction_ids=created)


def ask_what_it_was(cur, event: dict, row: dict, key: dict) -> None:
    """The ordinary "Apa ini?" once the owner says the money is not their own."""
    from app.services.notification_evidence import collect_facts
    from app.services.notification_processing import source_event
    from app.services.purpose_questions import attach_purpose_question

    accounts = owned_accounts(cur, str(event["user_id"]))
    observed = next(account for account in accounts if str(account["id"]) == str(row["account_id"]))
    attach_purpose_question(
        cur, event, collect_facts(source_event(event)), {"accounts": accounts}, observed=observed,
        transaction_id=str(row["id"]), key=key, own_money=False,
        current={"merchant": row["merchant"], "notes": row["name"], "category_id": row["category_id"],
                 "kakeibo": None, "offset_category_id": row["offset_category_id"]},
    )
