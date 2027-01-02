from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal

from app.core.config import settings
from app.i18n import account_language, t
from app.services.account_colours import INVESTMENT_ACCOUNT_COLOR
from app.services.arrival_sources import ASK, BASIS_FIELD, COMPLETE, WAIT, learned_arrival
from app.services.known_salary import KnownSalary, salary_applies, salary_doubt
from app.services.ledger_mutations import (
    LIQUID_ACCOUNT_TYPES, create_bilateral_movement, get_locked_ledger_balance, lock_owned_accounts,
    movement_kakeibo,
)
from app.services.merchant_memory import (
    PLACEHOLDER_COUNTERPARTIES, count_memory_hit, learn_from_model, normalize_key_text, signature_kind,
    stored_key_fields,
)
from app.services.movement_linkage import movement_name, self_transfer_name
from app.services.movement_pairing import (
    COMPLETION_KEY_PREFIX, PairingDecision, drop_observation, find_counterpart, flag_ambiguous,
    keeps_new_observation, leg_evidence, link_pair, load_accounts, mark_duplicate_observation,
    refresh_duplicate_results, same_arrival,
)
from app.services.notification_context import CANDIDATE_LIMIT, discover_candidates, sanitize_text
from app.services.notification_evidence import (
    EvidenceError, NotificationFacts, parse_idr_amount, unnamed_source_move,
)
from app.services.notification_interpretation import (
    DETERMINISTIC_SOURCES, Interpretation, record_shape_error, validate_interpretation,
)
from app.services.notification_resolution import (
    INSTITUTION_LABELS, category_system_key, institution_parent, main_endpoint, movement_categories,
    observed_endpoint, observed_endpoint_with_basis, pocket_endpoint, root_account_id, transfer_signature,
)
from app.services.notification_sender import sender_gate
from app.services.system_categories import hint_key, is_movement, is_name_matchable
from app.services.habits import HabitDecision
from app.services.investment_trades import record_trade
from app.services.provenance import (
    MERCHANT_MAX_LENGTH, Provenance, habit_provenance, normalize_merchant, notification_provenance,
)
from app.services.reimbursement_links import auto_link_exact_reimbursement
from app.services.set_aside import watch_move


# A second notification may confirm a movement role only when it arrives this close to it.
ROLE_CONFIRMATION_WINDOW_SECONDS = 30
# The owner often enters a pocket top-up at the purchase it pays for, hours before Jago reports the move
# (read-unrecognised-notifications D6: up to 14 hours observed).
HAND_ENTERED_MOVE_WINDOW = timedelta(hours=48)

# myBCA "Financial Diary" uses a fixed English category taxonomy; map it to the
# category names this app seeds so deterministic processing can resolve them.
BANK_CATEGORY_HINT_ALIASES = {
    # Indonesian starter names first, then the English ones (add-language-system D15), so a hint resolves
    # for an account seeded in either language.
    "shopping": ("Belanja", "Shopping"),
    "salary": ("Gaji", "Salary"),
    "food & beverage": ("Makanan & Minuman", "Makanan", "Food & drinks"),
    "food & beverages": ("Makanan & Minuman", "Makanan", "Food & drinks"),
    "transportation": ("Transportasi", "Transport"),
    "entertainment": ("Hiburan", "Entertainment"),
    "health": ("Kesehatan", "Health"),
    "education": ("Pendidikan",),
    "bills": ("Tagihan & Utilitas", "Tagihan", "Bills & utilities"),
    "payment": ("Tagihan & Utilitas", "Pembayaran", "Bills & utilities"),
    "account transfer": ("Transfer Keluar", "Transfer Masuk", "Transfer"),
    "transfer rekening": ("Transfer Keluar", "Transfer Masuk", "Transfer"),
    "miscellaneous": ("Lainnya", "Lain-lain"),
}


# How a payment without a merchant was made, by signature kind; the same word in both languages.
PAYMENT_CHANNELS = {"qris": "QRIS", "debit": "Debit"}


def hinted_categories(context: dict, categories: list[dict], hint: str | None) -> list[dict]:
    """The categories a parser hint names: a system hint by key, whatever the category is named (D7)."""
    if not hint:
        return []
    if key := hint_key(hint):
        return [row for row in categories if category_system_key(context, row) == key]
    # A name never reaches a system category: an English account's movement category is named "Transfer",
    # which the "account transfer" alias would otherwise file transfers to other people under.
    named = [row for row in categories if is_name_matchable(category_system_key(context, row))]
    exact = [row for row in named if row["name"].casefold() == hint.casefold()]
    if exact:
        return exact
    for alias in BANK_CATEGORY_HINT_ALIASES.get(hint.strip().casefold(), ()):
        matches = [row for row in named if row["name"].casefold() == alias.casefold()]
        if matches:
            return matches
    return []


def generic_description(facts: NotificationFacts, language: str) -> str:
    """The description of a notification that names no merchant, never a parser placeholder.

    A QRIS or debit payment without a bank category reads "QRIS BCA": what is known, nothing guessed.
    Written in the account's language at creation (D6); the bank's own hint text is kept as sent.
    """
    hint = " ".join((facts.parsed.category_hint or "").split())
    folded = hint.casefold()
    if folded in {"transfer masuk", "transfer keluar"}:
        if language == "id":
            return hint[:1].upper() + hint[1:].lower()
        return t(language, "notes.generic_transfer_in" if folded == "transfer masuk" else "notes.generic_transfer_out")
    channel = PAYMENT_CHANNELS.get(signature_kind(facts))
    if channel and facts.institution in INSTITUTION_LABELS:
        return f"{channel} {INSTITUTION_LABELS[facts.institution]}"
    kind = "expense" if facts.direction == "expense" else "income"
    if not hint or folded in {"pengeluaran", "pemasukan"} or folded in PLACEHOLDER_COUNTERPARTIES:
        return t(language, f"notes.generic_{kind}")
    if folded.startswith("pembayaran"):
        return hint
    return t(language, f"notes.generic_{kind}_hint", hint=hint)


# Doubts about a payment's classification, each worth a question. Movement doubts have their own flow in Tinjau.
CLASSIFICATION_DOUBTS = frozenset({"low_confidence", "model_flagged", "model_fallback", "uncertain_category"})


def notification_description(facts: NotificationFacts, context: dict) -> str:
    key = context.get("_classification_key") or {}
    if key.get("merchant"):
        return sanitize_text(key["merchant"])[:160]
    counterparty = " ".join((facts.parsed.counterparty or "").split())
    if counterparty and normalize_key_text(counterparty) not in PLACEHOLDER_COUNTERPARTIES:
        return sanitize_text(counterparty)[:160]
    return generic_description(facts, context["_language"])


def memory_interpretation(facts: NotificationFacts, context: dict) -> Interpretation | None:
    """Classification from the owner's merchant memory, or None when no owner entry applies (design D5)."""
    hit = context.get("_owner_memory_hit")
    endpoint_facts = context.get("facts") or {}
    if (not hit or facts.status != "candidate" or facts.direction not in {"expense", "income"} or not facts.amount
            or endpoint_facts.get("unresolved_names") or endpoint_facts.get("mapping_error")):
        return None
    try:
        observed = observed_endpoint(facts, context["accounts"])
    except EvidenceError:
        return None
    payload = {
        "outcome": "record", "direction": facts.direction,
        "description": sanitize_text(hit["notes"] or hit["merchant"] or notification_description(facts, context))[:160],
        "merchant": hit["merchant"], "account_id": str(observed["id"]),
        "source_account_id": None, "target_account_id": None,
        "category_id": hit["category_id"], "kakeibo": hit["kakeibo"],
        "amount_evidence": facts.amount_quotes[0], "direction_evidence": context.get("notification", facts.text)[:400],
        "source_evidence": "", "target_evidence": "", "candidate_transaction_id": None,
        "confidence": 1.0, "review_reason": "none",
    }
    return backend_interpretation(payload, allow_uncategorized=False)


def backend_interpretation(payload: dict, *, allow_uncategorized: bool) -> Interpretation:
    """An interpretation built by backend code; an incomplete one is a programming error, not model uncertainty."""
    interpretation = Interpretation.model_validate_json(json.dumps(payload))
    if problem := record_shape_error(interpretation, allow_uncategorized=allow_uncategorized):
        raise ValueError(f"Backend interpretation is incomplete: {problem}")
    return interpretation


def classify_without_model(facts: NotificationFacts, context: dict, *, fallback: bool = False) -> tuple[Interpretation, str]:
    """Owner memory first, then the deterministic path; returns the interpretation and its source."""
    if facts.needs_reading:
        # Only an accepted model reading proves wording the rules do not recognise (design D1).
        raise EvidenceError("settlement_unproven")
    proposal = memory_interpretation(facts, context)
    if proposal is not None:
        return proposal, "memory"
    return deterministic_interpretation(facts, context), "deterministic_fallback" if fallback else "deterministic"


def move_source(facts: NotificationFacts, parent: dict, accounts: list[dict]) -> dict:
    """A move's source: the named pocket, or for an unnamed one only the owner's answer, never the main pocket."""
    if unnamed_source_move(facts):
        chosen = next((row for row in accounts if str(row["id"]) == facts.confirmed_source_account_id), None)
        if not facts.confirmed_source_account_id or not chosen:
            raise EvidenceError("source_pocket_confirmation_required")
        return chosen
    return pocket_endpoint(facts.parsed.source_pocket, parent, accounts, institution="jago")


def hand_entered_moves(cur, user_id: str, facts: NotificationFacts, target_id: str, source_id: str | None) -> list[dict]:
    """The owner's own movements this unnamed-source notification may report (design D6).

    Inbound leg on the target with the same amount near the notification, not written from a notification,
    and not yet confirmed by one; with a source, its outbound leg must be on that pocket.
    """
    cur.execute(
        """SELECT t.id, t.movement_id FROM transactions t
           WHERE t.user_id = %s AND t.account_id = %s AND t.type = 'income' AND t.amount = %s
             AND t.movement_id IS NOT NULL
             AND (t.idempotency_key IS NULL OR t.idempotency_key NOT LIKE 'notification:%%')
             AND t.date BETWEEN %s AND %s
             AND (%s::uuid IS NULL OR EXISTS (
                 SELECT 1 FROM transactions o WHERE o.user_id = t.user_id AND o.movement_id = t.movement_id
                   AND o.type = 'expense' AND o.account_id = %s::uuid))
             AND NOT EXISTS (
                 SELECT 1 FROM notification_events e
                 WHERE e.user_id = t.user_id AND (e.movement_id = t.movement_id OR e.transaction_id IN (
                     SELECT l.id FROM transactions l WHERE l.user_id = t.user_id AND l.movement_id = t.movement_id)))
           ORDER BY abs(extract(epoch FROM t.date - %s)), t.id
           LIMIT 3
           FOR UPDATE OF t""",
        (user_id, target_id, facts.amount, facts.timestamp - HAND_ENTERED_MOVE_WINDOW,
         facts.timestamp + HAND_ENTERED_MOVE_WINDOW, source_id, source_id, facts.timestamp),
    )
    return cur.fetchall()


def confirm_hand_entered_move(cur, event: dict, facts: NotificationFacts, *, source_id: str | None) -> bool:
    """Record the event as the inbound report of the owner's own move when exactly one matches.

    Before the source answer several matches leave the decision to the answer; after it they are ambiguous.
    """
    from app.services.notification_source_pocket import move_target_id

    user_id = str(event["user_id"])
    target_id = move_target_id(cur, user_id, facts)
    if target_id is None:
        return False
    matches = hand_entered_moves(cur, user_id, facts, target_id, source_id)
    if len(matches) > 1 and source_id is not None:
        raise EvidenceError("ambiguous_existing_movement")
    if len(matches) != 1:
        return False
    leg = matches[0]
    cur.execute(
        "SELECT type, account_id, amount, name FROM transactions WHERE user_id = %s AND movement_id = %s",
        (user_id, leg["movement_id"]),
    )
    legs = {row["type"]: row for row in cur.fetchall()}
    cur.execute("SELECT id, name, parent_id FROM accounts WHERE user_id = %s", (user_id,))
    accounts = cur.fetchall()
    by_id = {str(account["id"]): account for account in accounts}
    snapshot = committed_snapshot(
        key=f"notification:{event['id']}", kind="internal_movement",
        description=legs["expense"]["name"] or t(account_language(cur, user_id)[0], "notes.movement"),
        amount=int(legs["expense"]["amount"]),
        source=account_label(by_id[str(legs["expense"]["account_id"])], accounts),
        target=account_label(by_id[str(legs["income"]["account_id"])], accounts),
    )
    signature = {"source_account_id": str(legs["expense"]["account_id"]), "target_account_id": target_id,
                 "currency": "IDR", "transfer": True, "source": "hand_entered"}
    save_recorded(cur, event, str(leg["id"]), snapshot, signature, movement_id=str(leg["movement_id"]),
                  provenance="role_confirmation", role="inbound")
    cur.execute("SELECT * FROM notification_events WHERE user_id = %s AND id = %s", (user_id, event["id"]))
    event.update(cur.fetchone())
    return True


def record_arrival_from(
    cur, event: dict, facts: NotificationFacts, context: dict, *, source: dict, target: dict, provenance: Provenance,
    evidence: dict | None = None,
) -> int:
    """Money that came from another account of the owner's, as they said (read-unrecognised-notifications D5) or
    as their earlier moves say (learn-arrival-sources D6); `evidence` is then stored with the event.

    Only the arrival is observed here, so it is recorded as the inbound leg and completed on the named account
    the way Tinjau completes a one-sided transfer: an unlinked matching leg already there is linked, otherwise
    the outbound leg is created and that account's own notification attaches to it later. Several possible legs
    leave the arrival waiting in Tinjau for the owner to choose.
    """
    from fastapi import HTTPException

    from app.services.movement_pairing import complete_movement

    user_id, event_id = str(event["user_id"]), str(event["id"])
    accounts = context["accounts"]
    _expense_category, income_category = movement_categories(context)
    lock_owned_accounts(cur, user_id, [str(source["id"]), str(target["id"])])
    lock_application_categories(cur, user_id, {income_category: "income"})
    leg_name = movement_name(cur, user_id, str(target["id"]))
    record_key = f"notification:{event_id}"
    cur.execute(
        """INSERT INTO transactions (user_id, account_id, category_id, type, amount, name, date, idempotency_key,
               source, review_status, classified_by, classification_confidence)
           VALUES (%s, %s, %s, 'income', %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
        (user_id, str(target["id"]), income_category, facts.amount, leg_name, facts.timestamp, record_key,
         *provenance.columns()),
    )
    tx_id = str(cur.fetchone()["id"])
    signature = {"source_account_id": str(source["id"]), "target_account_id": str(target["id"]),
                 "currency": "IDR", "transfer": True, "source": "owner_source", **(evidence or {})}
    try:
        with cur.connection.transaction():
            result = complete_movement(cur, user_id, tx_id, counterpart_account_id=str(source["id"]), role="source")
    except HTTPException:
        cur.execute("UPDATE transactions SET review_status = 'needs_review' WHERE user_id = %s AND id = %s",
                    (user_id, tx_id))
        snapshot = committed_snapshot(key=record_key, kind="income", description=leg_name, amount=facts.amount,
                                      source=None, target=account_label(target, accounts))
        if evidence:
            # Nothing was completed, so the move followed no habit; it waits in Tinjau like any one-sided transfer.
            signature = {key: value for key, value in signature.items() if key != BASIS_FIELD}
            signature["review_reasons"] = ["awaiting_counterpart"]
        save_recorded(cur, event, tx_id, snapshot, signature, role="inbound")
        cur.execute("UPDATE notification_events SET error_code = 'ambiguous_movement' WHERE id = %s", (event_id,))
        return 1
    snapshot = committed_snapshot(key=record_key, kind="internal_movement", description=leg_name, amount=facts.amount,
                                  source=account_label(source, accounts), target=account_label(target, accounts))
    save_recorded(cur, event, tx_id, snapshot, signature, movement_id=result["movement_id"], role="inbound")
    return 1 + int(bool(result.get("created_transaction_id")))


def deterministic_interpretation(facts: NotificationFacts, context: dict) -> Interpretation:
    if facts.needs_reading:
        raise EvidenceError("settlement_unproven")
    if facts.status != "candidate" or not facts.direction or not facts.amount:
        raise EvidenceError(facts.error_code or "direction_unproven")
    accounts = context["accounts"]
    source = target = observed = None
    category = None
    merchant = None
    if facts.direction == "internal_movement":
        if facts.institution != "jago":
            raise EvidenceError("incomplete_movement")
        parent = institution_parent(accounts, "jago")
        source = move_source(facts, parent, accounts)
        target = pocket_endpoint(facts.parsed.target_pocket, parent, accounts, institution="jago")
        if str(source["id"]) == str(target["id"]):
            raise EvidenceError("same_movement_endpoint")
        description = t(context["_language"], "notes.movement_to", account=target["name"])
    else:
        observed = observed_endpoint(facts, accounts)
        categories = [row for row in context["categories"] if row["kind"] == facts.direction]
        matches = []
        signature = transfer_signature(facts, context, str(observed["id"]))
        self_transfer = signature["transfer"] and signature["self_identity"]
        if self_transfer:
            matches = [row for row in categories if is_movement(category_system_key(context, row))]
        if not matches:
            matches = hinted_categories(context, categories, facts.parsed.category_hint)
        # No single category: the row is still recorded, uncategorised and flagged (design D1).
        category = matches[0] if len(matches) == 1 else None
        if self_transfer or (context.get("facts") or {}).get("counterparty_is_owner"):
            description = self_transfer_name(context["_language"], facts.direction)
        else:
            description = notification_description(facts, context)
            merchant = (context.get("_classification_key") or {}).get("merchant")
    payload = {
        "outcome": "record", "direction": facts.direction, "description": description, "merchant": merchant,
        "account_id": str(observed["id"]) if observed else None,
        "source_account_id": str(source["id"]) if source else None,
        "target_account_id": str(target["id"]) if target else None,
        "category_id": str(category["id"]) if category else None, "kakeibo": None,
        "amount_evidence": facts.amount_quotes[0], "direction_evidence": context.get("notification", facts.text)[:400],
        "source_evidence": "", "target_evidence": "", "candidate_transaction_id": None,
        "confidence": 1.0, "review_reason": "none",
    }
    return backend_interpretation(payload, allow_uncategorized=True)




def reconciliation_flag(cur, user_id: str, event_id: str, account_id: str, amount: int) -> None:
    if get_locked_ledger_balance(cur, user_id, account_id) < amount:
        cur.execute(
            """UPDATE accounts SET reconciliation_required = TRUE,
               reconciliation_reason = 'settled_notification_negative_balance',
               reconciliation_event_id = %s, updated_at = NOW() WHERE user_id = %s AND id = %s""",
            (event_id, user_id, account_id),
        )


def account_label(account: dict, accounts: list[dict]) -> str:
    parent = next((row for row in accounts if str(row["id"]) == str(account.get("parent_id"))), None)
    label = f"{parent['name']} · {account['name']}" if parent else account["name"]
    return sanitize_text(label)[:220]


def committed_snapshot(*, key: str, kind: str, description: str, amount: int, source: str | None, target: str | None) -> dict:
    return {"record_key": key, "type": kind, "description": sanitize_text(description)[:160],
            "source": source, "target": target, "amount": amount, "currency": "IDR"}


def confirm_completed_movement(cur, event: dict, facts: NotificationFacts, account_id: str, signature: dict, accounts: list[dict]) -> bool:
    """Attach a leg the owner already completed on Tinjau to this notification instead of recording it again.

    Completion creates the missing leg with the other leg's date, so the bank's own notification for it can
    arrive later (a frozen companion, a pending pocket question). One matching completed leg with no
    notification of its own is this leg; several make the event ambiguous.
    """
    user_id = str(event["user_id"])
    cur.execute(
        """SELECT t.id, t.movement_id FROM transactions t
           WHERE t.user_id = %s AND t.account_id = %s AND t.type = %s AND t.amount = %s
             AND t.movement_id IS NOT NULL AND t.idempotency_key LIKE %s
             AND abs(extract(epoch FROM t.date - %s)) <= %s
             AND NOT EXISTS (SELECT 1 FROM notification_events e WHERE e.user_id = t.user_id AND e.transaction_id = t.id)
           ORDER BY abs(extract(epoch FROM t.date - %s)), t.id
           LIMIT 2
           FOR UPDATE OF t""",
        (user_id, account_id, facts.direction, facts.amount, f"{COMPLETION_KEY_PREFIX}%", facts.timestamp,
         settings.notification_pairing_window_seconds, facts.timestamp),
    )
    matches = cur.fetchall()
    if not matches:
        return False
    if len(matches) > 1:
        raise EvidenceError("ambiguous_existing_movement")
    leg = matches[0]
    cur.execute(
        "SELECT type, account_id, amount, name FROM transactions WHERE user_id = %s AND movement_id = %s",
        (user_id, leg["movement_id"]),
    )
    legs = {row["type"]: row for row in cur.fetchall()}
    by_id = {str(account["id"]): account for account in accounts}
    snapshot = committed_snapshot(
        key=f"notification:{event['id']}", kind="internal_movement",
        description=legs["expense"]["name"] or t(account_language(cur, str(event["user_id"]))[0], "notes.movement"),
        amount=int(legs["expense"]["amount"]),
        source=account_label(by_id[str(legs["expense"]["account_id"])], accounts),
        target=account_label(by_id[str(legs["income"]["account_id"])], accounts),
    )
    role = "outbound" if facts.direction == "expense" else "inbound"
    save_recorded(cur, event, str(leg["id"]), snapshot, signature, movement_id=str(leg["movement_id"]),
                  provenance="role_confirmation", role=role)
    return True


def save_recorded(cur, event: dict, tx_id: str, snapshot: dict, signature: dict, *, movement_id: str | None = None, provenance: str = "observed_leg", role: str | None = None):
    cur.execute(
        """UPDATE notification_events SET processing_state = 'recorded', transaction_id = %s,
           result_key = %s, result_snapshot = %s, interpretation = %s, movement_id = %s,
           provenance_kind = %s, confirmed_role = %s, error_code = NULL,
           lease_token = NULL, lease_expires_at = NULL, active_question = NULL, updated_at = NOW()
           WHERE user_id = %s AND id = %s""",
        (tx_id, snapshot["record_key"], json.dumps(snapshot), json.dumps(signature), movement_id,
         provenance, role, str(event["user_id"]), str(event["id"])),
    )
    if movement_id:
        watch_move(cur, str(event["user_id"]), str(event["id"]), movement_id)


def lock_application_categories(cur, user_id: str, expected: dict[str, str]):
    cur.execute(
        """SELECT id, kind FROM categories WHERE user_id = %s AND id = ANY(%s)
           AND is_archived = FALSE ORDER BY id FOR SHARE""",
        (user_id, sorted(expected)),
    )
    current = {str(row["id"]): row["kind"] for row in cur.fetchall()}
    if current != expected:
        raise EvidenceError("invalid_current_category")


def resolve_record(
    facts: NotificationFacts, proposal: Interpretation, context: dict, *, allow_uncategorized: bool = False
) -> dict:
    validate_interpretation(proposal, facts, context, allow_uncategorized=allow_uncategorized)
    accounts = context["accounts"]
    if proposal.direction == "internal_movement":
        if facts.institution != "jago":
            raise EvidenceError("incomplete_movement")
        parent = institution_parent(accounts, "jago")
        source = move_source(facts, parent, accounts)
        target = pocket_endpoint(facts.parsed.target_pocket, parent, accounts, institution="jago")
        if str(source["id"]) != str(proposal.source_account_id) or str(target["id"]) != str(proposal.target_account_id):
            raise EvidenceError("conflicting_movement_endpoints")
        if str(source["id"]) == str(target["id"]):
            raise EvidenceError("same_movement_endpoint")
        expense_category, income_category = movement_categories(context)
        return {
            "source": source, "target": target, "observed": None,
            "expense_category": expense_category, "income_category": income_category,
            "category_id": expense_category, "kakeibo": movement_kakeibo(source, target),
        }
    observed = observed_endpoint(facts, accounts, proposal)
    account_id = str(observed["id"])
    if account_id != str(proposal.account_id):
        raise EvidenceError("conflicting_observed_account")
    signature = transfer_signature(facts, context, account_id)
    category_id = str(proposal.category_id) if proposal.category_id else None
    kakeibo = proposal.kakeibo
    description = proposal.description
    if signature["transfer"] and signature["self_identity"]:
        expense_category, income_category = movement_categories(context)
        category_id = expense_category if facts.direction == "expense" else income_category
        kakeibo = None
        description = self_transfer_name(context["_language"], facts.direction)
    elif (context.get("facts") or {}).get("counterparty_is_owner"):
        description = self_transfer_name(context["_language"], facts.direction)
    return {
        "description": description,
        "observed": observed, "signature": signature, "category_id": category_id,
        "source": observed if facts.direction == "expense" else None,
        "target": observed if facts.direction == "income" else None, "kakeibo": kakeibo,
    }


def apply_interpretation(
    cur, event: dict, facts: NotificationFacts, proposal: Interpretation, context: dict, *, source: str = "ai"
) -> int:
    from app.services.notification_source_pocket import resolved_facts, source_pocket_gate

    if source_pocket_gate(cur, event, facts):
        return 0
    facts = resolved_facts(cur, event, facts)
    allow_uncategorized = source in DETERMINISTIC_SOURCES
    validate_interpretation(proposal, facts, context, allow_uncategorized=allow_uncategorized)
    if proposal.outcome != "record":
        state = "ignored" if proposal.outcome == "ignored" else "needs_review"
        cur.execute("UPDATE notification_events SET processing_state = %s, error_code = %s, lease_token = NULL, lease_expires_at = NULL WHERE id = %s", (state, "model_uncertain" if state == "needs_review" else None, event["id"]))
        return 0
    source_name = source
    provenance = notification_provenance(source_name, proposal.confidence)
    review_reasons = []
    if source_name == "ai":
        if proposal.confidence < settings.notification_review_confidence_threshold:
            review_reasons.append("low_confidence")
        if proposal.review_reason != "none":
            review_reasons.append("model_flagged")
    elif source_name == "deterministic_fallback":
        review_reasons.append("model_fallback")
    memory_hit = context.get("_owner_memory_hit") if source_name == "memory" else None
    user_id, event_id = str(event["user_id"]), str(event["id"])
    accounts = context["accounts"]
    key = f"notification:{event_id}"
    resolved = resolve_record(facts, proposal, context, allow_uncategorized=allow_uncategorized)
    if proposal.direction == "internal_movement":
        if unnamed_source_move(facts) and confirm_hand_entered_move(
                cur, event, facts, source_id=facts.confirmed_source_account_id):
            return 0
        source, target = resolved["source"], resolved["target"]
        if unnamed_source_move(facts) and root_account_id(accounts, str(source["id"])) != root_account_id(accounts, str(target["id"])):
            return record_arrival_from(cur, event, facts, context, source=source, target=target, provenance=provenance)
        exp_category, inc_category = resolved["expense_category"], resolved["income_category"]
        locked = lock_owned_accounts(cur, user_id, [str(source["id"]), str(target["id"])])
        lock_application_categories(cur, user_id, {exp_category: "expense", inc_category: "income"})
        reconciliation_flag(cur, user_id, event_id, str(source["id"]), facts.amount)
        result = create_bilateral_movement(
            cur, user_id=user_id, source_id=str(source["id"]), target_id=str(target["id"]),
            amount=facts.amount, name=proposal.description, tx_date=facts.timestamp,
            expense_category_id=exp_category, income_category_id=inc_category,
            source_account=locked[str(source["id"])], target_account=locked[str(target["id"])],
            idempotency_key=key, allow_negative=True, provenance=provenance,
        )
        snapshot = committed_snapshot(key=key, kind="internal_movement", description=proposal.description,
                                      amount=facts.amount, source=account_label(source, accounts), target=account_label(target, accounts))
        signature = {"source_account_id": str(source["id"]), "target_account_id": str(target["id"]),
                     "currency": "IDR", "transfer": True, "source": source_name}
        if facts.pocket_basis:
            signature["pocket_habit"] = facts.pocket_basis
        save_recorded(cur, event, result["expense_transaction_id"], snapshot, signature, movement_id=result["movement_id"], provenance="complete_movement")
        return 2
    return record_observed_leg(
        cur, event, facts, context, observed=resolved["observed"], category_id=resolved["category_id"],
        kakeibo=resolved["kakeibo"], description=resolved["description"],
        signature={**resolved["signature"], "source": source_name}, provenance=provenance,
        merchant=proposal.merchant, review_reasons=review_reasons,
        offset_category_id=memory_hit["offset_category_id"] if memory_hit else None,
        memory_id=memory_hit["memory_id"] if memory_hit else None,
    )


def record_observed_leg(
    cur, event: dict, facts: NotificationFacts, context: dict, *, observed: dict,
    category_id: str | None, kakeibo: str | None, description: str, signature: dict, provenance: Provenance,
    merchant: str | None = None, review_reasons: list[str] | None = None,
    offset_category_id: str | None = None, memory_id: str | None = None, arrival_guard: bool = True,
    pair_counterpart: bool = True,
) -> int:
    """Record one observed leg, linking it to a unique counterpart leg when evidence allows.

    Without a counterpart the leg is recorded alone and flagged needs_review for every doubt about its
    classification. A merchant-less leg gets a neutral name and a purpose question, and a named one gets
    the question when its classification is in doubt (ask-when-payment-is-unclear D1, D4). A second app's
    report of a leg already recorded books nothing (recognise-one-arrival-seen-twice D1, D2), unless
    `arrival_guard` is off because the owner asked to record it separately.
    """
    from app.services.notification_evidence import requires_source_pocket
    from app.services.notification_source_pocket import resolved_facts, source_pocket_gate

    if source_pocket_gate(cur, event, facts):
        return 0
    facts = resolved_facts(cur, event, facts)
    if requires_source_pocket(facts) and str(observed["id"]) != facts.confirmed_source_account_id:
        raise EvidenceError("conflicting_observed_account")
    user_id, event_id = str(event["user_id"]), str(event["id"])
    accounts = context["accounts"]
    record_key = f"notification:{event_id}"
    account_id = str(observed["id"])
    signature = {**signature, "category_id": category_id, "kakeibo": kakeibo,
                 "account_basis": signature.get("account_basis") or account_basis(facts, accounts, account_id)}
    if facts.pocket_basis:
        # Recorded on the pocket the owner's agreeing choices name; shown as learned (learn-payment-pockets D7).
        signature["pocket_habit"] = facts.pocket_basis
    if facts.parsed.rdn_deposit:
        signature["rdn_deposit"] = True
        signature["deposit_source"] = facts.institution
        if confirm_existing_deposit(cur, event, facts, account_id, signature):
            return 0
    if confirm_completed_movement(cur, event, facts, account_id, signature, accounts):
        return 0
    candidates = discover_candidates(cur, user_id, facts)
    overflow = len(candidates) > CANDIDATE_LIMIT
    possible_complete = [
        row for row in candidates
        if row["movement_id"] and str(row["account_id"]) == account_id and row["type"] == facts.direction
        and abs((row["post_time"] - facts.timestamp).total_seconds()) < ROLE_CONFIRMATION_WINDOW_SECONDS
    ]
    if possible_complete:
        confirmations = {}
        role = "outbound" if facts.direction == "expense" else "inbound"
        for candidate in possible_complete:
            evidence = candidate.get("evidence") or {}
            remote = evidence.get("target_account_id") if role == "outbound" else evidence.get("source_account_id")
            if (candidate["provenance_kind"] == "complete_movement" and signature["transfer"]
                    and signature["remote_account_id"] == remote and signature["self_identity"]):
                confirmations[str(candidate["movement_id"])] = candidate
        if len(confirmations) != 1 or overflow:
            raise EvidenceError("ambiguous_existing_movement")
        candidate = next(iter(confirmations.values()))
        cur.execute("SELECT 1 FROM notification_events WHERE user_id = %s AND movement_id = %s AND confirmed_role = %s", (user_id, candidate["movement_id"], role))
        if cur.fetchone():
            raise EvidenceError("movement_role_consumed")
        save_recorded(cur, event, str(candidate["id"]), candidate["result_snapshot"], signature,
                      movement_id=str(candidate["movement_id"]), provenance="role_confirmation", role=role)
        return 0
    arrival = None
    replaced = None
    if arrival_guard:
        arrival = same_arrival(cur, user_id, {
            "event_id": event_id, "transaction_id": None, "type": facts.direction, "amount": facts.amount,
            "account_id": account_id, "post_time": facts.timestamp, "institution": facts.institution,
            "remote_account_id": signature.get("remote_account_id"),
        }, load_accounts(cur, user_id))
        if arrival.original and arrival.replace_original:
            # The owner's account link keeps this report and skips the second report recorded first.
            replaced = arrival.original
            drop_observation(cur, user_id, replaced)
        elif arrival.original and not arrival.reporting_link_id and keeps_new_observation(
                signature["account_basis"], arrival.original):
            # The recorded leg came from a default-pocket fallback and this one names its account (D2).
            replaced = arrival.original
            drop_observation(cur, user_id, replaced)
        elif arrival.original:
            # A second observation; with an account link it is skipped, otherwise it waits in Tinjau.
            original = arrival.original
            mark_duplicate_observation(
                cur, user_id, event_id, str(original["id"]), original["result_key"], original["result_snapshot"],
                {**signature, **stored_key_fields(context.get("_classification_key")),
                 "duplicate_of_event_id": str(original["event_id"]), "review_reasons": []},
                reporting_link_id=arrival.reporting_link_id,
            )
            return 0
    in_movement_category = category_id in movement_category_ids(context)
    if pair_counterpart:
        pairing = find_counterpart(cur, user_id, {
            "id": None, "type": facts.direction, "account_id": account_id, "amount": facts.amount,
            "date": facts.timestamp, "evidence": leg_evidence({
                "event_id": event_id, "evidence": signature, "movement_category": in_movement_category,
                "account_id": account_id, "type": facts.direction,
            }, load_accounts(cur, user_id)),
        }, gap_seconds=settings.notification_pairing_window_seconds)
    else:
        # Recorded on its own at the owner's request; the owner links it in Tinjau if it is a movement.
        pairing = PairingDecision()
    counterpart = pairing.counterpart
    held, sender_description = sender_gate(
        cur, event, facts, context, observed, signature, proven_movement=counterpart is not None,
    )
    if held:
        return 0
    if sender_description is not None:
        description = sender_description
    if counterpart:
        movement_categories(context)
    key = context.get("_classification_key")
    reasons = [] if counterpart else list(review_reasons or [])
    if not counterpart and category_id is None:
        reasons.append("uncertain_category")
    doubtful_arrivals = list(arrival.doubtful_ids) if arrival and not counterpart else []
    if not counterpart and (pairing.ambiguous or doubtful_arrivals):
        reasons.append("ambiguous_movement")
    if not counterpart and in_movement_category:
        reasons.append("awaiting_counterpart")
    self_transfer = bool((signature.get("transfer") and signature.get("self_identity"))
                         or (context.get("facts") or {}).get("counterparty_is_owner"))
    ask_purpose = bool(
        not counterpart and key and key["merchant_less"] and not self_transfer
        and provenance.classified_by != "owner" and not in_movement_category
    )
    guess = {"merchant": merchant, "notes": description}
    if (key and key["merchant_less"] and not self_transfer and sender_description is None
            and provenance.classified_by != "owner"):
        # The model may propose a name from an earlier payment; only an answer makes it this payment's name.
        description, merchant = notification_description(facts, context), None
    habit = recordable_habit(context, facts, account_id, signature, ask_purpose=ask_purpose,
                             ambiguous=bool(pairing.ambiguous))
    if habit is not None:
        # The owner's repeated answers replace the automatic classification and its doubts
        # (learn-habits-to-ask-less D7).
        category_id, kakeibo = habit.category_id, habit.kakeibo
        description = habit.name or generic_description(facts, context["_language"])
        merchant = habit.merchant
        provenance = habit_provenance()
        reasons, ask_purpose = [], False
        signature = {**signature, "category_id": category_id, "kakeibo": kakeibo, "source": "habit",
                     "habit": habit.basis()}
    salary = None
    if ask_purpose and not pairing.ambiguous and not doubtful_arrivals and sender_description is None:
        salary = recordable_salary(context, account_id)
    if salary is not None:
        # It fits the salaries the owner confirmed (record-known-salary D1); the detection then confirms the receipt.
        category_id, kakeibo = salary.latest.category_id, None
        description = salary.latest.name or generic_description(facts, context["_language"])
        merchant = salary.latest.merchant
        provenance = habit_provenance()
        reasons, ask_purpose = [], False
        signature = {**signature, "category_id": category_id, "kakeibo": None, "source": "habit", **salary.evidence()}
    elif doubt := salary_doubt(context, account_id):
        signature = {**signature, **doubt.evidence()}
    origin = None
    if (facts.direction == "income" and salary is None and pair_counterpart and not counterpart and not pairing.ambiguous
            and not doubtful_arrivals and not memory_id and sender_description is None
            and provenance.classified_by != "owner"
            and (self_transfer or in_movement_category or (key and key["merchant_less"]))):
        origin = learned_arrival(cur, event, facts, receiving_account_id=account_id)
    if origin and origin.outcome == COMPLETE:
        # The owner's earlier moves agree on the other side, so the move completes itself (learn-arrival-sources D4).
        source = next(row for row in accounts if str(row["id"]) == origin.account_id)
        return record_arrival_from(
            cur, event, facts, context, source=source, target=observed, provenance=habit_provenance(),
            evidence={**signature, **stored_key_fields(key), "source": "habit", "review_reasons": [],
                      "category_id": movement_categories(context)[1], "kakeibo": None,
                      BASIS_FIELD: origin.basis()},
        )
    if origin and origin.outcome == WAIT and not in_movement_category:
        # The sending app reports these moves by itself: file it as one side and wait for that report (D3).
        category_id, kakeibo = movement_categories(context)[1], None
        description, merchant = self_transfer_name(context["_language"], facts.direction), None
        signature = {**signature, "category_id": category_id, "kakeibo": None}
        in_movement_category, ask_purpose = True, False
        reasons = ["awaiting_counterpart"]
    ask_about_shop = bool(
        not counterpart and key and key["merchant"] and not self_transfer and provenance.classified_by != "owner"
        and not in_movement_category and "ambiguous_movement" not in reasons
        and CLASSIFICATION_DOUBTS.intersection(reasons)
    )
    ask_source = bool(origin and origin.outcome == ASK)
    ask_purpose = ask_purpose or ask_about_shop
    if ask_purpose or ask_source:
        reasons.append("purpose_question")
    if reasons and provenance.review_status == "auto":
        provenance = replace(provenance, review_status="needs_review")
    signature = {**signature, **stored_key_fields(key), "review_reasons": reasons}
    stored_merchant = None if self_transfer else normalize_merchant((merchant or "")[:MERCHANT_MAX_LENGTH])
    locked_ids = [account_id]
    if counterpart:
        cur.execute("SELECT id FROM transactions WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, counterpart["id"]))
        if not cur.fetchone():
            raise EvidenceError("counterpart_changed")
        locked_ids.append(str(counterpart["account_id"]))
    locked = lock_owned_accounts(cur, user_id, locked_ids)
    if any(row["type"] not in LIQUID_ACCOUNT_TYPES or row.get("instrument_type") for row in locked.values()):
        raise EvidenceError("invalid_current_account")
    expected_categories = {category_id: facts.direction} if category_id else {}
    if counterpart:
        exp_category, inc_category = movement_categories(context)
        expected_categories.update({exp_category: "expense", inc_category: "income"})
    lock_application_categories(cur, user_id, expected_categories)
    if facts.direction == "expense":
        reconciliation_flag(cur, user_id, event_id, account_id, facts.amount)
    cur.execute(
        """INSERT INTO transactions (user_id, account_id, category_id, type, amount, name, date, kakeibo_type, idempotency_key,
               merchant, offset_category_id, source, review_status, classified_by, classification_confidence)
           VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING id""",
        (user_id, account_id, category_id, facts.direction, facts.amount,
         sanitize_text(description), facts.timestamp, kakeibo if category_id else None, record_key,
         stored_merchant, offset_category_id if facts.direction == "income" else None, *provenance.columns()),
    )
    tx_id = str(cur.fetchone()["id"])
    if facts.direction == "income" and not counterpart and offset_category_id is None:
        auto_link_exact_reimbursement(cur, user_id, tx_id)
    snapshot = committed_snapshot(key=record_key, kind=facts.direction, description=description,
                                  amount=facts.amount, source=account_label(observed, accounts) if facts.direction == "expense" else None,
                                  target=account_label(observed, accounts) if facts.direction == "income" else None)
    if counterpart:
        expense_id = tx_id if facts.direction == "expense" else str(counterpart["id"])
        income_id = tx_id if facts.direction == "income" else str(counterpart["id"])
        other = next(row for row in accounts if str(row["id"]) == str(counterpart["account_id"]))
        source = observed if facts.direction == "expense" else other
        target = other if facts.direction == "expense" else observed
        leg_name = movement_name(cur, user_id, str(target["id"]))
        # Links equal legs; a known fee on the outbound leg becomes its own expense (link_pair).
        result = link_pair(cur, user_id, expense_id, income_id, fee=pairing.fee, name=leg_name)
        snapshot = committed_snapshot(key=counterpart["result_key"] or record_key, kind="internal_movement",
                                      description=leg_name, amount=facts.amount - pairing.fee if facts.direction == "expense" else facts.amount,
                                      source=account_label(source, accounts), target=account_label(target, accounts))
        if counterpart.get("event_id"):
            # The counterpart's classification doubts and purpose question ended with the pairing (design D1).
            cur.execute(
                """UPDATE notification_events SET movement_id = %s, confirmed_role = %s, result_snapshot = %s,
                       active_question = CASE WHEN active_question ->> 'type' = 'purpose' THEN NULL
                                              ELSE active_question END
                   WHERE user_id = %s AND id = %s""",
                (result["movement_id"], "inbound" if facts.direction == "expense" else "outbound", json.dumps(snapshot), user_id, counterpart["event_id"]),
            )
        save_recorded(cur, event, tx_id, snapshot, signature, movement_id=result["movement_id"],
                      role="outbound" if facts.direction == "expense" else "inbound")
        refresh_duplicate_results(cur, user_id, [str(counterpart["id"])], snapshot["record_key"], snapshot)
    else:
        save_recorded(cur, event, tx_id, snapshot, signature)
        if pairing.ambiguous or doubtful_arrivals:
            cur.execute("UPDATE notification_events SET error_code = 'ambiguous_movement' WHERE id = %s", (event_id,))
            flag_ambiguous(cur, user_id, [*pairing.ambiguous_ids, *doubtful_arrivals])
        if ask_source:
            from app.services.arrival_questions import attach_source_question

            attach_source_question(cur, event, facts, context, observed=observed, transaction_id=tx_id, origin=origin)
        elif ask_purpose:
            from app.services.purpose_questions import attach_purpose_question

            attach_purpose_question(
                cur, event, facts, context, observed=observed, transaction_id=tx_id, key=key,
                current={"merchant": normalize_merchant((guess["merchant"] or "")[:MERCHANT_MAX_LENGTH]),
                         "notes": sanitize_text(sender_description or guess["notes"])[:160],
                         "category_id": category_id, "kakeibo": kakeibo if facts.direction == "expense" else None,
                         "offset_category_id": None},
            )
        if facts.direction == "expense" and "awaiting_counterpart" in reasons and not pairing.ambiguous:
            from app.services.topup_learning import auto_record

            # A debit the owner converted into the same product again and again becomes that top-up
            # (clarify-review-and-learn-topups D8); otherwise it keeps waiting with a suggestion.
            auto_record(cur, user_id, tx_id)
    if replaced:
        mark_duplicate_observation(cur, user_id, str(replaced["event_id"]), tx_id, snapshot["record_key"], snapshot,
                                   None, reporting_link_id=arrival.reporting_link_id if arrival else None)
    if memory_id:
        count_memory_hit(cur, user_id, memory_id)
    if provenance.classified_by == "ai" and provenance.review_status == "auto" and not counterpart:
        learn_from_model(cur, user_id, key, {
            "merchant": stored_merchant, "name": sanitize_text(description)[:160], "category_id": category_id,
            "kakeibo_type": kakeibo if facts.direction == "expense" else None, "offset_category_id": None,
        })
    return 1


def account_basis(facts: NotificationFacts, accounts: list[dict], account_id: str) -> str:
    """How the leg's account was chosen; an account other than the notification's own endpoint is named."""
    try:
        endpoint, basis = observed_endpoint_with_basis(facts, accounts)
    except EvidenceError:
        return "named"
    return basis if str(endpoint["id"]) == account_id else "named"


def recordable_habit(
    context: dict, facts: NotificationFacts, account_id: str, signature: dict, *, ask_purpose: bool, ambiguous: bool,
) -> HabitDecision | None:
    """The habit that records this leg without a question, or None (learn-habits-to-ask-less D6, D7).

    Only a leg that would otherwise get "Apa ini?" qualifies: an unpaired merchant-less expense on the
    account the habit was learned for, not transfer-shaped and not competing for a movement counterpart.
    """
    habit = context.get("_habit")
    if (not habit or not habit["decision"].auto or not ask_purpose or facts.direction != "expense"
            or ambiguous or signature.get("transfer") or habit["account_id"] != account_id):
        return None
    decision = habit["decision"]
    if not any(str(row["id"]) == decision.category_id and row["kind"] == "expense" for row in context["categories"]):
        return None
    return decision


def recordable_salary(context: dict, account_id: str) -> KnownSalary | None:
    """The known salary that records this arrival without a question, or None."""
    salary = context.get("_salary")
    if not salary_applies(context) or salary.account_id != account_id:
        return None
    if not any(str(row["id"]) == salary.latest.category_id and row["kind"] == "income" for row in context["categories"]):
        return None
    return salary


def movement_category_ids(context: dict) -> set[str]:
    return {str(row["id"]) for row in context["categories"] if is_movement(category_system_key(context, row))}


# The broker confirms an RDN deposit hours after the bank reports it (observed: 3 h).
DEPOSIT_CONFIRMATION_WINDOW = timedelta(hours=48)


def confirm_existing_deposit(cur, event: dict, facts: NotificationFacts, account_id: str, signature: dict) -> bool:
    """Attach a second report of the same RDN deposit (bank vs broker) to the first one.

    Returns True when the event was recorded as a confirmation and no transaction is needed.
    """
    user_id = str(event["user_id"])
    cur.execute(
        """SELECT n.id AS event_id, n.transaction_id, n.result_snapshot
           FROM notification_events n JOIN transactions t ON t.id = n.transaction_id AND t.user_id = n.user_id
           WHERE n.user_id = %s AND n.processing_state = 'recorded' AND n.id <> %s
             AND n.interpretation ->> 'rdn_deposit' = 'true'
             AND n.interpretation ->> 'deposit_source' <> %s
             AND n.interpretation ->> 'deposit_confirmed_by' IS NULL
             AND t.account_id = %s AND t.type = 'income' AND t.amount = %s
             AND n.post_time BETWEEN %s AND %s
           ORDER BY n.post_time FOR UPDATE OF n""",
        (user_id, str(event["id"]), facts.institution, account_id, facts.amount,
         facts.timestamp - DEPOSIT_CONFIRMATION_WINDOW, facts.timestamp + DEPOSIT_CONFIRMATION_WINDOW),
    )
    matches = cur.fetchall()
    if len(matches) != 1:
        return False
    original = matches[0]
    cur.execute(
        """UPDATE notification_events SET interpretation = interpretation || %s::jsonb
           WHERE user_id = %s AND id = %s""",
        (json.dumps({"deposit_confirmed_by": str(event["id"])}), user_id, original["event_id"]),
    )
    save_recorded(cur, event, str(original["transaction_id"]), original["result_snapshot"],
                  {**signature, "confirms_event": str(original["event_id"])}, provenance="deposit_confirmation")
    return True


def apply_manual_resolution(
    cur, event: dict, facts: NotificationFacts, context: dict, *, direction: str, amount: int,
    account_id: str, category_id: str, description: str, kakeibo: str | None, arrival_guard: bool = True,
) -> int:
    """Record an owner-chosen interpretation of an unresolved event, then run the pairing pass."""
    accounts = context["accounts"]
    observed = next((row for row in accounts if str(row["id"]) == account_id), None)
    if not observed or observed.get("type") not in LIQUID_ACCOUNT_TYPES or observed.get("instrument_type"):
        raise EvidenceError("invalid_account_reference")
    category = next((row for row in context["categories"] if str(row["id"]) == category_id), None)
    if not category or category["kind"] != direction:
        raise EvidenceError("invalid_category_reference")
    # The owner named the account, so it is the confirmed source of an unnamed Jago pocket as well.
    resolved_facts = replace(facts, status="candidate", error_code=None, amount=amount, direction=direction,
                             confirmed_source_account_id=account_id)
    try:
        signature = transfer_signature(resolved_facts, context, account_id)
    except EvidenceError:
        signature = {
            "account_id": account_id, "direction": direction, "currency": resolved_facts.currency,
            "transfer": False, "self_identity": False, "remote_account_id": None, "reference_hash": None,
            "root_account_id": root_account_id(accounts, account_id),
            "external_counterparty": bool((context.get("facts") or {}).get("external_counterparty")),
        }
    return record_observed_leg(
        cur, event, resolved_facts, context, observed=observed, category_id=category_id,
        kakeibo=kakeibo if direction == "expense" else None, description=description,
        signature={**signature, "source": "manual", "account_basis": "named"},
        provenance=notification_provenance("manual", None), arrival_guard=arrival_guard,
    )


def apply_broker_trade(cur, event: dict, facts: NotificationFacts, context: dict) -> int:
    parsed = facts.parsed
    if facts.institution != "stockbit" or not parsed.investment_action or not parsed.lots or not parsed.price_per_unit:
        raise EvidenceError("unsupported_broker_event")
    if facts.amount != parsed.price_per_unit:
        raise EvidenceError("conflicting_trade_price")
    quantities = re.findall(r"\b([\d.,]+)\s+lot\b", facts.text, re.I)
    if not quantities or any(parse_idr_amount(value) != parsed.lots for value in quantities):
        raise EvidenceError("conflicting_trade_quantity")
    amount = parsed.lots * 100 * parsed.price_per_unit
    if amount > 9_223_372_036_854_775_807:
        raise EvidenceError("invalid_trade_amount")
    user_id, event_id = str(event["user_id"]), str(event["id"])
    broker = institution_parent(context["accounts"], "stockbit")
    funding_id = broker.get("default_funding_account_id")
    funding = next((row for row in context["accounts"] if str(row["id"]) == str(funding_id)), None)
    if not funding or funding["type"] not in {"bank", "cash", "wallet", "ewallet"} or funding.get("instrument_type"):
        raise EvidenceError("broker_funding_missing")
    cur.execute("SELECT * FROM accounts WHERE user_id = %s AND parent_id = %s AND instrument_symbol = %s AND is_archived = FALSE ORDER BY id FOR UPDATE", (user_id, broker["id"], parsed.instrument_symbol))
    positions = cur.fetchall()
    if len(positions) > 1:
        raise EvidenceError("ambiguous_broker_position")
    units = Decimal(parsed.lots * 100)
    price = parsed.price_per_unit
    if not positions:
        if parsed.investment_action != "buy":
            raise EvidenceError("broker_position_missing")
        cur.execute(
            """INSERT INTO accounts (user_id, parent_id, name, type, initial_balance, instrument_type,
               instrument_symbol, units, avg_buy_price, last_price, last_price_at, color)
               VALUES (%s, %s, %s, 'investment', 0, 'stock', %s, 0, 0, %s, NOW(), %s) RETURNING *""",
            (user_id, broker["id"], parsed.symbol, parsed.instrument_symbol, price, INVESTMENT_ACCOUNT_COLOR),
        )
        position = cur.fetchone()
    else:
        position = positions[0]
    if parsed.investment_action == "sell" and units > (position.get("units") or 0):
        raise EvidenceError("broker_units_exceeded")
    exp_category, inc_category = movement_categories(context)
    source, target = (funding, position) if parsed.investment_action == "buy" else (position, funding)
    locked = lock_owned_accounts(cur, user_id, [str(source["id"]), str(target["id"])])
    lock_application_categories(cur, user_id, {exp_category: "expense", inc_category: "income"})
    if parsed.investment_action == "buy":
        reconciliation_flag(cur, user_id, event_id, str(funding_id), amount)
    cur.execute("UPDATE accounts SET last_price = %s, last_price_at = NOW() WHERE user_id = %s AND id = %s", (price, user_id, position["id"]))
    key = f"notification:{event_id}"
    trade_note = "notes.stock_buy" if parsed.investment_action == "buy" else "notes.stock_sell"
    description = t(context["_language"], trade_note, count=parsed.lots, symbol=parsed.symbol)
    result = create_bilateral_movement(
        cur, user_id=user_id, source_id=str(source["id"]), target_id=str(target["id"]), amount=amount,
        name=description, tx_date=facts.timestamp, expense_category_id=exp_category, income_category_id=inc_category,
        source_account=locked[str(source["id"])], target_account=locked[str(target["id"])],
        idempotency_key=key, is_trade=True, allow_negative=True,
        provenance=notification_provenance(None, None),
    )
    record_trade(cur, user_id, result["movement_id"], locked[str(position["id"])],
                 action=parsed.investment_action, units=units, price=Decimal(price))
    snapshot = committed_snapshot(key=key, kind="internal_movement", description=description, amount=amount,
                                  source=account_label(source, context["accounts"]), target=account_label(target, context["accounts"]))
    save_recorded(cur, event, result["expense_transaction_id"], snapshot, {"trade": True}, movement_id=result["movement_id"], provenance="broker_trade")
    return 2
