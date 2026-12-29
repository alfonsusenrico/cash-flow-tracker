"""What a typed capture still lacks: facts, memory, model context, account and category resolution, and
the one question to ask next (design D1–D4).
"""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import datetime, timezone
from typing import NamedTuple
from uuid import uuid4
from zoneinfo import ZoneInfo


from app.core.config import settings
from app.errors import ErrorCode, api_error
from app.services.capture_normalization import CAPTURE_CONTEXT_BYTE_LIMIT
from app.services.capture_parsing import parse_capture
from app.i18n import account_language, t
from app.services.capture_time import CaptureDateError, moment_label
from app.services.item_learning import NO_DECISION, item_account, item_pillars, owner_item_groups
from app.services.ledger_mutations import LIQUID_ACCOUNT_TYPES
from app.services.merchant_memory import load_memory, merchant_match_key, owner_identity, owner_memory_hit
from app.services.notification_context import sanitize_text
from app.services.pocket_learning import PocketDecision
from app.services.system_categories import reportable_key_sql


ACCOUNT_OPTION_LIMIT = 6
CATEGORY_OPTION_LIMIT = 5
TIME_OPTION_LIMIT = 7
# Question types every phone answers; a client lists `time` in `question_types` to be asked the time.
LEGACY_QUESTION_TYPES = ("amount", "kind", "account", "category")
QUESTION_TYPES = (*LEGACY_QUESTION_TYPES, "time")
HISTORY_WINDOW = 5
HISTORY_AGREEMENT = 3
MODEL_ACCOUNT_THRESHOLD = 0.85
SIMILAR_HISTORY_LIMIT = 10
SIMILAR_WORD_LIMIT = 5
SIMILAR_WORD_MIN_LENGTH = 3
CATEGORY_USAGE_DAYS = 90
KINDS = ("expense", "income", "movement")
KIND_OPTIONS = ("expense", "income", "movement")
# Accounts each kind needs: an expense leaves a source, income arrives in a target, a movement needs both.
KIND_ROLES = {"expense": ("source",), "income": ("target",), "movement": ("source", "target")}
# Message keys of the questions; the text is rendered in the account's language when asked (D5).
AMOUNT_PROMPTS = {
    "missing": "questions.capture.amount_missing",
    "invalid": "questions.capture.amount_invalid",
    "several": "questions.capture.amount_several",
}
ACCOUNT_PROMPTS = {
    ("expense", "source"): "questions.capture.account_from",
    ("income", "target"): "questions.capture.account_into",
    ("movement", "source"): "questions.capture.account_from",
    ("movement", "target"): "questions.capture.account_to",
}


def processing_settings():
    # The processor's settings object, so the AI switch and thresholds have one source in tests too.
    from app.services.notification_processing import settings as current

    return current


# --- Owner data ---------------------------------------------------------------------------------


def owner_accounts(cur, user_id: str) -> list[dict]:
    cur.execute(
        """SELECT id, name, type, parent_id, default_pocket_id, instrument_type
           FROM accounts WHERE user_id = %s AND is_archived = FALSE ORDER BY name, id""",
        (user_id,),
    )
    return [{**row, "id": str(row["id"]), "parent_id": str(row["parent_id"]) if row["parent_id"] else None,
             "default_pocket_id": str(row["default_pocket_id"]) if row["default_pocket_id"] else None}
            for row in cur.fetchall()]


def owner_account_aliases(cur, user_id: str) -> list[dict]:
    cur.execute(
        """SELECT al.name_display AS name, al.account_id FROM notification_account_aliases al
           JOIN accounts a ON a.id = al.account_id AND a.user_id = al.user_id AND a.is_archived = FALSE
           WHERE al.user_id = %s ORDER BY al.name_display, al.id""",
        (user_id,),
    )
    return [{"name": row["name"], "account_id": str(row["account_id"])} for row in cur.fetchall()]


def liquid_leaves(accounts: list[dict]) -> dict[str, dict]:
    """Accounts that can hold a capture: liquid, not an instrument, and without active pockets."""
    parents = {row["parent_id"] for row in accounts if row["parent_id"]}
    return {row["id"]: row for row in accounts
            if row["type"] in LIQUID_ACCOUNT_TYPES and not row["instrument_type"] and row["id"] not in parents}


def credit_leaves(accounts: list[dict]) -> dict[str, dict]:
    """Active top-level credit accounts eligible as movement targets for credit-bill payments."""
    return {row["id"]: row for row in accounts if row["type"] == "credit" and not row.get("parent_id")}


def account_label(account: dict, accounts: list[dict]) -> str:
    parent = next((row for row in accounts if row["id"] == account.get("parent_id")), None)
    return f"{parent['name']} · {account['name']}" if parent else account["name"]


def reportable_categories(cur, user_id: str, kind: str | None = None) -> dict[str, dict]:
    cur.execute(
        f"""SELECT id, name, kind, kakeibo_type, offsets_spending FROM categories
           WHERE user_id = %s AND is_archived = FALSE AND {reportable_key_sql("categories")}
             AND (%s::text IS NULL OR kind = %s)
           ORDER BY kind, name, id""",
        (user_id, kind, kind),
    )
    return {str(row["id"]): row for row in cur.fetchall()}


def default_pillar(kind: str, category: dict | None) -> str | None:
    """The category's own pillar; a category without one leaves the expense unclassified, never `need`."""
    if kind != "expense":
        return None
    return (category or {}).get("kakeibo_type")


# --- Facts, memory and model context --------------------------------------------------------------


def capture_facts(cur, user_id: str, request: dict) -> tuple[dict, list[dict], list[dict]]:
    accounts = owner_accounts(cur, user_id)
    aliases = owner_account_aliases(cur, user_id)
    try:
        facts = parse_capture(request["text"], request["device_time"], accounts=accounts, aliases=aliases,
                              tz=settings.tz)
    except CaptureDateError:
        raise api_error(422, ErrorCode.INVALID_CAPTURE_DATE) from None
    return {**facts.as_dict(), "sent_at": request["device_time"].isoformat()}, accounts, aliases


def capture_key(facts: dict) -> str | None:
    return merchant_match_key(facts["phrase"]) if facts["phrase"] else None


def phrase_words(facts: dict) -> list[str]:
    words = [word for word in facts["phrase"].split() if len(word) >= SIMILAR_WORD_MIN_LENGTH and not word.isdigit()]
    return list(dict.fromkeys(words))[:SIMILAR_WORD_LIMIT]


def memory_state(cur, user_id: str, facts: dict) -> dict:
    """Owner memory for the capture key: the hit that skips the model, the remembered account, close entries."""
    key = capture_key(facts)
    kind = facts["kind"] or facts["kind_guess"]
    entries = load_memory(cur, user_id, key) if key else []
    exact = entries[0] if entries and entries[0]["match_key"] == key else None
    hit = None
    if key and kind in {"expense", "income"}:
        hit = owner_memory_hit(entries, {"match_key": key, "key_kind": "merchant"}, kind)
        if hit:
            hit["kind"] = kind
    words = set(phrase_words(facts))
    close = [{"match_key": row["match_key"], "merchant": row["display_merchant"], "description": row["notes"],
              "category_id": str(row["category_id"]), "kind": row["category_kind"], "kakeibo": row["kakeibo_type"],
              "source": row["source"]}
             for row in entries
             if row["match_key"] == key or words & set(row["match_key"].removeprefix("merchant:").split())]
    return {
        "hit": hit, "close": close[:10],
        "account_id": str(exact["account_id"]) if exact and exact["account_id"] else None,
    }


def similar_rows(cur, user_id: str, facts: dict, kind: str | None = None) -> list[dict]:
    """Past expense and income rows sharing a word with the capture, owner-confirmed first."""
    words = phrase_words(facts)
    if not words:
        return []
    patterns = [f"%{word}%" for word in words]
    cur.execute(
        f"""SELECT t.merchant, LEFT(t.name, 160) AS description, t.category_id, t.type, t.amount, t.account_id,
                  CASE WHEN t.type = 'expense' THEN COALESCE(t.kakeibo_type, c.kakeibo_type) END AS kakeibo,
                  (t.classified_by = 'owner'
                   OR (t.review_status = 'reviewed' AND t.classified_by IS DISTINCT FROM 'habit')) AS owner_confirmed
           FROM transactions t
           JOIN categories c ON c.id = t.category_id AND c.user_id = t.user_id AND c.is_archived = FALSE
           WHERE t.user_id = %s AND t.movement_id IS NULL AND t.type IN ('expense', 'income')
             AND (%s::text IS NULL OR t.type = %s) AND {reportable_key_sql("c")}
             AND (t.name ILIKE ANY(%s) OR t.merchant ILIKE ANY(%s))
           ORDER BY owner_confirmed DESC, t.date DESC, t.id
           LIMIT %s""",
        (user_id, kind, kind, patterns, patterns, SIMILAR_HISTORY_LIMIT),
    )
    return cur.fetchall()


def context_bytes(context: dict) -> int:
    return len(json.dumps(context, default=str, ensure_ascii=False).encode("utf-8"))


def needs_item_group(facts: dict) -> bool:
    """An expense or income phrase has an item group; a movement's accounts never come from one."""
    return bool(facts["phrase"]) and (facts["kind"] or facts["kind_guess"]) in {"expense", "income"}


def model_context(cur, user_id: str, request: dict, facts: dict, memory: dict, accounts: list[dict],
                  aliases: list[dict], *, group_known: bool = True) -> dict | None:
    """Sanitised model input within the byte budget; None when even the minimum does not fit.

    The owner's item groups are sent only when the phrase's group is not known without the model.
    """
    identity = owner_identity(cur, user_id)
    leaves = liquid_leaves(accounts)
    names = {}
    for alias in aliases:
        names.setdefault(alias["account_id"], []).append(sanitize_text(alias["name"], identity)[:100])
    categories = reportable_categories(cur, user_id).values()
    mentioned = [account_label(leaves[item], accounts) for mention in facts["mentions"]
                 for item in mention["candidates"] if item in leaves]
    sent_at = request["device_time"].astimezone(ZoneInfo(settings.tz))
    time_facts = facts.get("time") or {}
    unresolved = time_facts.get("status") == "unresolved"
    context = {
        "text": sanitize_text(request["text"], identity),
        "facts": {"kind": facts["kind"], "kind_guess": facts["kind_guess"], "amount": facts["amount"],
                  "local_date": facts["date"][:10], "sent_at": sent_at.isoformat(timespec="minutes"),
                  "sent_weekday": sent_at.strftime("%A"),
                  "time_phrase": " ".join(time_facts.get("hints") or []) if unresolved else None,
                  "time_day": (time_facts.get("explicit_date") or time_facts.get("day")) if unresolved else None,
                  "accounts": [sanitize_text(label, identity)[:150] for label in mentioned]},
        "categories": [{"id": str(row["id"]), "name": sanitize_text(row["name"], identity)[:100], "kind": row["kind"],
                        "default_kakeibo": row["kakeibo_type"]} for row in categories],
        "accounts": [{"id": account_id, "label": sanitize_text(account_label(row, accounts), identity)[:150],
                      "type": row["type"], "aliases": names.get(account_id, [])[:5]}
                     for account_id, row in leaves.items()],
        "memory": [{"merchant": sanitize_text(item["merchant"], identity)[:120] or None,
                    "description": sanitize_text(item["description"], identity)[:160] or None,
                    "category_id": item["category_id"], "kakeibo": item["kakeibo"], "source": item["source"]}
                   for item in memory["close"]],
        "similar_history": [{"merchant": sanitize_text(row["merchant"], identity)[:120] or None,
                             "description": sanitize_text(row["description"], identity)[:160],
                             "category_id": str(row["category_id"]), "type": row["type"], "kakeibo": row["kakeibo"],
                             "account_id": str(row["account_id"]), "owner_confirmed": bool(row["owner_confirmed"])}
                            for row in similar_rows(cur, user_id, facts)],
    }
    # The owner's tags reach the model only when the text may mark one, so ordinary captures send no more.
    context["tags"] = active_tags(cur, user_id, identity) if has_tag_wording(request["text"]) else []
    if not group_known and needs_item_group(facts):
        context["item_groups"] = owner_item_groups(cur, user_id, identity)
    for field in ("similar_history", "memory", "item_groups", "tags"):
        while context.get(field) and context_bytes(context) > CAPTURE_CONTEXT_BYTE_LIMIT:
            context[field].pop()
    return context if context_bytes(context) <= CAPTURE_CONTEXT_BYTE_LIMIT else None


# Most recently used first, so the cap keeps the tags the owner is likely to mean.
CONTEXT_TAG_LIMIT = 200


def active_tags(cur, user_id: str, identity: list[str]) -> list[dict]:
    """The owner's active tags as `{id, name}`, most recently used first."""
    cur.execute(
        """SELECT tag.id, tag.name FROM tags tag
           LEFT JOIN LATERAL (SELECT MAX(link.created_at) AS used_at FROM transaction_tags link
                              WHERE link.tag_id = tag.id) used ON TRUE
           WHERE tag.user_id = %s AND tag.archived_at IS NULL
           ORDER BY used.used_at DESC NULLS LAST, tag.created_at DESC, tag.id
           LIMIT %s""",
        (user_id, CONTEXT_TAG_LIMIT),
    )
    return [{"id": str(row["id"]), "name": sanitize_text(row["name"], identity)[:40]} for row in cur.fetchall()]


def model_unavailable(provider) -> str | None:
    from app.services.openai_notification_provider import configuration_error

    current = processing_settings()
    if provider is None:
        return "ai_disabled"
    return configuration_error(current) or current.capture_configuration_error


def needs_classification(facts: dict, memory: dict) -> bool:
    kind = facts["kind"] or facts["kind_guess"]
    return kind in {"expense", "income"} and bool(facts["phrase"]) and memory["hit"] is None


# Wording that may mark the entry with a tag: a label before a colon at the start, a hashtag, or the word "tag".
# It only decides that the model reads the text; the model decides whether a tag is meant (transaction-tags D4).
TAG_WORDING = re.compile(r"^\s*[^\d\s:][^:]{0,39}:\s|#\w|\btag\b", re.IGNORECASE)


def has_tag_wording(text: str) -> bool:
    return bool(TAG_WORDING.search(text or ""))


def needs_model(facts: dict, memory: dict, text: str = "") -> bool:
    """The model is asked to classify, to read a time phrase the parser flagged but could not place, or to read
    the tags the text may mark."""
    return (needs_classification(facts, memory) or (facts.get("time") or {}).get("status") == "unresolved"
            or has_tag_wording(text))


# --- Resolution and questions ----------------------------------------------------------------------


def resolved_amount(draft: dict) -> int | None:
    return draft["owner"].get("amount") or draft["facts"]["amount"]


def client_question_types(draft: dict) -> frozenset[str]:
    return frozenset((draft.get("client") or {}).get("question_types") or LEGACY_QUESTION_TYPES)


def resolved_time(draft: dict) -> dict | None:
    """The capture's local moment with its basis and evidence (D3–D6); None while the owner must be asked."""
    answered = draft["owner"].get("time")
    if answered:
        return answered
    facts = draft["facts"]
    time_facts = facts.get("time")
    if not time_facts:
        # Captures stored before times were understood keep the date they were parsed with.
        return {"date": facts["date"], "basis": None, "evidence": None}
    if time_facts["status"] in {"none", "resolved"}:
        return {"date": facts["date"], "basis": time_facts["basis"], "evidence": time_facts["evidence"]}
    model_time = draft.get("model_time")
    if model_time and not model_time.get("suggestion_only"):
        return {"date": model_time["date"], "basis": "model", "evidence": model_time["evidence"]}
    if "time" not in client_question_types(draft):
        # A phone that cannot answer a time question keeps the parsed day at the device's time of day.
        if time_facts.get("day"):
            return {"date": facts["date"], "basis": "parsed", "evidence": time_facts["evidence"]}
        return {"date": facts["date"], "basis": "device_time", "evidence": None}
    return None


def time_question(draft: dict, language: str) -> dict:
    """"Jam berapa?" (or "Hari apa?") with the plausible moments as chips and a free-text answer."""
    facts = draft["facts"]
    time_facts = facts["time"]
    sent_at = datetime.fromisoformat(facts["sent_at"])
    moments = [datetime.fromisoformat(item) for item in time_facts["options"]]
    model_time = draft.get("model_time")
    if model_time and model_time.get("suggestion_only"):
        moments.insert(0, datetime.fromisoformat(model_time["date"]))
    if time_facts["status"] == "unresolved" or time_facts["reason"] in {"conflict", "future"}:
        moments.append(datetime.fromisoformat(facts["date"]))
    options, seen = [], set()
    for moment in moments:
        if moment in seen or moment > sent_at:
            continue
        seen.add(moment)
        options.append({"id": f"t{len(options) + 1}", "label": moment_label(language, moment, sent_at, settings.tz),
                        "date": moment.astimezone(ZoneInfo(settings.tz)).isoformat()})
        if len(options) == TIME_OPTION_LIMIT:
            break
    prompt = "questions.capture.day" if time_facts.get("day_question") else "questions.capture.time"
    return question("time", prompt, language, reason=time_facts["reason"] or time_facts["status"], options=options,
                    allows_text=True)


def resolved_kind(draft: dict) -> str | None:
    """The kind is certain from the word table or the owner; the model can only flag it (D2, D4)."""
    if draft["owner"].get("kind"):
        return draft["owner"]["kind"]
    kind = draft["facts"]["kind"]
    model = draft.get("model")
    if kind in {"expense", "income"} and model and model["type"] != kind:
        return None
    return kind


def account_history(cur, user_id: str, draft: dict, kind: str, role: str, other_id: str | None) -> list[str]:
    """Accounts of the latest rows with the same key, or of movements sharing the known endpoint (D3)."""
    if kind == "movement":
        if not other_id:
            return []
        own_role, other_role = ("outbound", "inbound") if role == "source" else ("inbound", "outbound")
        cur.execute(
            """SELECT mine.account_id FROM transactions mine
               JOIN transactions other ON other.user_id = mine.user_id AND other.movement_id = mine.movement_id
                    AND other.movement_role = %s
               WHERE mine.user_id = %s AND mine.movement_role = %s AND other.account_id = %s
               ORDER BY mine.date DESC, mine.id DESC LIMIT %s""",
            (other_role, user_id, own_role, other_id, HISTORY_WINDOW),
        )
        return [str(row["account_id"]) for row in cur.fetchall()]
    key = capture_key(draft["facts"])
    if not key:
        return []
    cur.execute(
        """SELECT t.account_id FROM transactions t
           WHERE t.user_id = %(user_id)s AND t.type = %(kind)s AND t.movement_id IS NULL
             AND (t.id IN (SELECT transaction_id FROM text_captures
                           WHERE user_id = %(user_id)s AND match_key = %(key)s AND status = 'recorded'
                             AND transaction_id IS NOT NULL)
                  OR ('merchant:' || lower(regexp_replace(btrim(t.merchant), '[[:space:]]+', ' ', 'g'))) = %(key)s)
           ORDER BY t.date DESC, t.id DESC LIMIT %(limit)s""",
        {"user_id": user_id, "kind": kind, "key": key, "limit": HISTORY_WINDOW},
    )
    return [str(row["account_id"]) for row in cur.fetchall()]


class AccountChoice(NamedTuple):
    """One role's account: resolved with its basis, or the accounts to offer first and the one to preselect."""

    account_id: str | None
    basis: str | None
    offered_first: list[str]
    suggested: str | None = None


def item_learned(cur, user_id: str, draft: dict, kind: str, leaves: dict, other_id: str | None) -> PocketDecision:
    """The account the capture's item group learned (learn-accounts-by-item D2); movements learn none."""
    group = (draft.get("item") or {}).get("group")
    if kind == "movement" or not group:
        return NO_DECISION
    eligible = {item for item in leaves if item != other_id}
    return item_account(cur, user_id, group, kind, eligible)


def learned_pillars(cur, user_id: str, draft: dict, kind: str) -> dict[str, str]:
    """The pillar per category the capture's item group learned (follow-owner-pillar D3); only expenses have one."""
    group = (draft.get("item") or {}).get("group")
    return item_pillars(cur, user_id, group) if kind == "expense" and group else {}


def account_for(cur, user_id: str, draft: dict, kind: str, role: str, leaves: dict, other_id: str | None,
                use_history: bool) -> AccountChoice:
    """One role's account in the D3 order, with the item group's account after the exact phrase's."""
    answered = draft["owner"].get("accounts", {}).get(role)
    if answered:
        return AccountChoice(answered, "owner", [])
    mentions = [item for item in draft["facts"]["mentions"] if kind != "movement" or item["role"] == role]
    candidates = sorted({item for mention in mentions for item in mention["candidates"]
                         if item in leaves and item != other_id})
    if mentions:
        # An explicit mention is never overridden by memory or history; more than one match is asked, with the
        # item's learned account preselected when it is one of them.
        if len(candidates) == 1 and all(set(mention["candidates"]) & set(candidates) for mention in mentions):
            return AccountChoice(candidates[0], "mention", [])
        learned = item_learned(cur, user_id, draft, kind, leaves, other_id) if use_history else NO_DECISION
        if learned.account_id in candidates:
            others = [item for item in candidates if item != learned.account_id]
            return AccountChoice(None, None, [learned.account_id, *others], learned.account_id)
        return AccountChoice(None, None, candidates)
    if not use_history:
        return AccountChoice(None, None, [])
    if kind != "movement":
        remembered = draft["memory"].get("account_id")
        if remembered in leaves:
            return AccountChoice(remembered, "memory", [])
    history = [item for item in account_history(cur, user_id, draft, kind, role, other_id)
               if item in leaves and item != other_id]
    if history:
        account_id, count = Counter(history).most_common(1)[0]
        if count >= HISTORY_AGREEMENT:
            return AccountChoice(account_id, "history", [])
    learned = item_learned(cur, user_id, draft, kind, leaves, other_id)
    if learned.auto:
        return AccountChoice(learned.account_id, "item", [])
    model = draft.get("model")
    if (kind != "movement" and model and model["account_id"] in history
            and model["account_confidence"] >= MODEL_ACCOUNT_THRESHOLD):
        return AccountChoice(model["account_id"], "model", [])
    if learned.account_id:
        return AccountChoice(None, None, [learned.account_id], learned.account_id)
    return AccountChoice(None, None, [])


def resolve_accounts(cur, user_id: str, draft: dict, kind: str,
                     leaves: dict, accounts: list[dict] | None = None) -> tuple[dict, str | None, list[str], str | None]:
    """Resolved accounts by role, the first unresolved role, its preferred options and its preselected one."""
    roles = KIND_ROLES[kind]
    credit = credit_leaves(accounts or []) if kind == "movement" else {}
    target_leaves = {**leaves, **credit} if credit else leaves

    def role_leaves(role: str) -> dict:
        return target_leaves if kind == "movement" and role == "target" else leaves

    resolved: dict[str, str] = {}
    for role in roles:
        choice = account_for(cur, user_id, draft, kind, role, role_leaves(role), None, use_history=False)
        if choice.account_id:
            resolved[role] = choice.account_id
    unresolved: dict[str, AccountChoice] = {}
    for role in roles:
        if role in resolved:
            continue
        other = next((resolved[item] for item in roles if item != role and item in resolved), None)
        choice = account_for(cur, user_id, draft, kind, role, role_leaves(role), other, use_history=True)
        if choice.account_id:
            resolved[role] = choice.account_id
        else:
            unresolved[role] = choice
    if kind == "movement" and resolved.get("source") and resolved.get("source") == resolved.get("target"):
        resolved.pop("target")
    missing = next((role for role in roles if role not in resolved), None)
    if missing is None:
        return resolved, None, [], None
    choice = unresolved.get(missing, AccountChoice(None, None, []))
    return resolved, missing, choice.offered_first, choice.suggested


def classification_for(cur, user_id: str, draft: dict, kind: str) -> dict | None:
    """Category and pillar from the owner's answer, owner memory, or a confident model (D4).

    The pillar the owner gives the item comes before the model's (follow-owner-pillar D3).
    """
    categories = reportable_categories(cur, user_id, kind)
    answered = draft["owner"].get("category")
    if answered and answered["category_id"] in categories:
        return {**answered, "by": "owner"}
    hit = draft["memory"].get("hit")
    if hit and hit["kind"] == kind and hit["category_id"] in categories:
        return {"category_id": hit["category_id"], "kakeibo": hit["kakeibo"],
                "offset_category_id": hit["offset_category_id"], "merchant": hit["merchant"],
                "description": hit["notes"], "by": "memory"}
    model = draft.get("model")
    threshold = processing_settings().capture_confidence_threshold
    if (model and model["category_id"] in categories and model["category_kind"] == kind
            and model["category_confidence"] >= threshold):
        pillar = learned_pillars(cur, user_id, draft, kind).get(model["category_id"], model["kakeibo"])
        return {"category_id": model["category_id"], "kakeibo": pillar, "offset_category_id": None,
                "merchant": model["merchant"], "description": model["description"], "by": "model",
                "confidence": model["category_confidence"]}
    return None


def account_options(cur, user_id: str, leaves: dict, accounts: list[dict], preferred: list[str],
                    exclude: str | None) -> list[dict]:
    """Up to six liquid accounts, the mentioned ones first, then the most recently used."""
    cur.execute(
        """SELECT account_id, MAX(date) AS last_used FROM transactions
           WHERE user_id = %s AND account_id = ANY(%s::uuid[]) GROUP BY account_id""",
        (user_id, list(leaves)),
    )
    last_used = {str(row["account_id"]): row["last_used"] for row in cur.fetchall()}
    floor = datetime.min.replace(tzinfo=timezone.utc)
    ranked = sorted((item for item in leaves if item not in preferred),
                    key=lambda item: (-(last_used.get(item) or floor).timestamp(), leaves[item]["name"].casefold()))
    ordered = [item for item in [*preferred, *ranked] if item != exclude][:ACCOUNT_OPTION_LIMIT]
    return [{"id": item, "label": account_label(leaves[item], accounts), "type": leaves[item]["type"]}
            for item in ordered]


def category_options(cur, user_id: str, draft: dict, kind: str) -> list[dict]:
    """Up to five ranked categories with their pillar: model, memory, similar rows, recent use, then by name."""
    categories = reportable_categories(cur, user_id, kind)
    ranked: list[tuple[str, str | None]] = []
    model = draft.get("model")
    if model and model["category_kind"] == kind and model["category_id"]:
        ranked.append((model["category_id"], model["kakeibo"]))
    ranked.extend((item["category_id"], item["kakeibo"]) for item in draft["memory"]["close"] if item["kind"] == kind)
    ranked.extend((str(row["category_id"]), row["kakeibo"]) for row in similar_rows(cur, user_id, draft["facts"], kind))
    cur.execute(
        """SELECT category_id, COUNT(*) AS uses FROM transactions
           WHERE user_id = %s AND type = %s AND movement_id IS NULL AND category_id IS NOT NULL
             AND date > NOW() - make_interval(days => %s)
           GROUP BY category_id ORDER BY uses DESC, category_id LIMIT 20""",
        (user_id, kind, CATEGORY_USAGE_DAYS),
    )
    ranked.extend((str(row["category_id"]), None) for row in cur.fetchall())
    ranked.extend((category_id, None) for category_id in sorted(categories, key=lambda item: categories[item]["name"]))
    learned = learned_pillars(cur, user_id, draft, kind)
    options, seen = [], set()
    for category_id, pillar in ranked:
        if category_id not in categories or category_id in seen:
            continue
        seen.add(category_id)
        category = categories[category_id]
        options.append({
            "id": f"c{len(options) + 1}", "category_id": category_id, "label": category["name"],
            "kakeibo": (learned.get(category_id) or pillar or default_pillar(kind, category)) if kind == "expense" else None,
        })
        if len(options) == CATEGORY_OPTION_LIMIT:
            break
    return options


def question(kind: str, prompt_code: str, language: str, *, role: str | None = None, reason: str | None = None,
             options: list[dict] | None = None, allows_text: bool = False, allows_other: bool = False) -> dict:
    """A follow-up stored with the capture in the account's language at creation, with its code (D5, D6)."""
    return {"question_id": str(uuid4()), "type": kind, "role": role, "reason": reason,
            "prompt": t(language, prompt_code), "prompt_code": prompt_code, "prompt_params": {},
            "language": language, "options": options or [], "allows_text": allows_text, "allows_other": allows_other}


def evaluate(cur, user_id: str, draft: dict) -> tuple[dict | None, dict | None]:
    """(question, plan): the first missing field asked in the order amount, time, kind, account, category."""
    facts = draft["facts"]
    language, _region = account_language(cur, user_id)
    amount = resolved_amount(draft)
    if amount is None:
        reason = facts["amount_issue"] or "missing"
        return question("amount", AMOUNT_PROMPTS[reason], language, reason=reason, allows_text=True), None
    moment = resolved_time(draft)
    if moment is None:
        return time_question(draft, language), None
    kind = resolved_kind(draft)
    if kind is None:
        options = [{"id": option, "label": t(language, f"labels.kind.{option}")} for option in KIND_OPTIONS]
        return question("kind", "questions.capture.kind", language, options=options), None
    accounts = owner_accounts(cur, user_id)
    leaves = liquid_leaves(accounts)
    resolved, missing, preferred, suggested = resolve_accounts(cur, user_id, draft, kind, leaves, accounts=accounts)
    if missing:
        exclude = next((resolved[role] for role in KIND_ROLES[kind] if role != missing and role in resolved), None)
        options = account_options(cur, user_id, leaves, accounts, preferred, exclude)
        asked = question("account", ACCOUNT_PROMPTS[(kind, missing)], language, role=missing, options=options,
                         allows_other=True)
        # The same field as the source-pocket question: the owner's likely account, preselected but not chosen.
        if suggested in {option["id"] for option in options}:
            asked["suggested_account_id"] = suggested
        return asked, None
    classification = None
    if kind != "movement":
        classification = classification_for(cur, user_id, draft, kind)
        if classification is None:
            return question("category", "questions.capture.category", language,
                            options=category_options(cur, user_id, draft, kind), allows_other=True), None
    return None, {"kind": kind, "amount": amount, "accounts": resolved, "classification": classification,
                  "time": moment}
