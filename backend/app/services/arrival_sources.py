"""Where arriving money comes from, learned from the moves the owner completed (learn-arrival-sources).

Some own transfers are reported only by the receiving app, such as cash put into the bank at a machine. The
source of earlier arrivals of the same kind decides the next one when it agrees strongly enough; otherwise the
owner is asked. Deterministic statistics with the rule of payment pockets, no model.

Evidence is read from recorded moves, so there is nothing to backfill:
- the account on the other side of a completed arrival (weight 1);
- the account the owner put there instead of an automatic one (a correction, weight 2);
- "Bukan dari akun saya", or an automatic completion the owner took apart (weight 1 and 2);
- a side that had its own notification, which means the sending app reports such moves by itself.
An automatic completion the owner left alone is not evidence: an unnoticed wrong source must not teach.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime

from app.core.config import settings
from app.services.merchant_memory import SUPPORTED_PACKAGES, text_signature
from app.services.movement_pairing import COMPLETION_MATCH_WINDOW
from app.services.pocket_learning import ANSWER_WEIGHT, CORRECTION_WEIGHT, EVIDENCE_WINDOW, SCAN_LIMIT, decide

logger = logging.getLogger(__name__)

# Choices that name no account of the owner's.
REPORTED = "reported"
EXTERNAL = "external"
# Where an event keeps the automatic source and the owner's "Bukan dari akun saya".
BASIS_FIELD = "arrival_habit"
ANSWER_FIELD = "arrival_answer"
# A question holds five suggestions; the last one is "Bukan dari akun saya".
OPTION_LIMIT = 4

COMPLETE, ASK, WAIT = "complete", "ask", "wait"


@dataclass(frozen=True)
class ArrivalSource:
    """What the owner's earlier moves say about an arrival: complete it, ask about it, or wait for the other app."""

    outcome: str
    account_id: str | None = None
    agreeing: int = 0
    support: int = 0
    options: list[str] = field(default_factory=list)

    def basis(self) -> dict:
        return {"account_id": self.account_id, "agreeing": self.agreeing, "support": self.support}


def row_choice(row: dict) -> tuple[str, int] | None:
    """The owner's choice recorded by one arrival, as (source, weight), or None when it teaches nothing."""
    interpretation = row.get("interpretation") or {}
    automatic = interpretation.get(BASIS_FIELD)
    source = str(row["source_account_id"]) if row.get("source_account_id") else None
    if source is None:
        if automatic:
            return EXTERNAL, CORRECTION_WEIGHT
        return (EXTERNAL, ANSWER_WEIGHT) if interpretation.get(ANSWER_FIELD) == EXTERNAL else None
    if row["source_reported"]:
        return REPORTED, ANSWER_WEIGHT
    if automatic:
        return None if source == automatic["account_id"] else (source, CORRECTION_WEIGHT)
    return source, ANSWER_WEIGHT


def arrival_rows(
    cur, user_id: str, *, account_id: str | None = None, institution: str | None = None,
    exclude_event_id: str | None = None, limit: int = SCAN_LIMIT,
) -> list[dict]:
    """Arrivals with a decided source, newest first: the event, its receiving account and the other side."""
    packages = sorted(package for package, name in SUPPORTED_PACKAGES.items() if institution in (None, name))
    cur.execute(
        """SELECT n.*, arrived.account_id AS receiving_account_id, arrived.movement_id AS arrival_movement_id,
                  other.account_id AS source_account_id,
                  EXISTS (SELECT 1 FROM notification_events reported
                          WHERE reported.user_id = n.user_id AND reported.transaction_id = other.id) AS source_reported
           FROM notification_events n
           JOIN transactions arrived ON arrived.user_id = n.user_id AND arrived.id = n.transaction_id
                AND arrived.type = 'income'
           LEFT JOIN transactions other ON other.user_id = n.user_id AND other.movement_id = arrived.movement_id
                AND other.type = 'expense'
           WHERE n.user_id = %(user_id)s AND lower(n.package_name) = ANY(%(packages)s)
             AND n.processing_state = 'recorded'
             AND (%(account_id)s::uuid IS NULL OR arrived.account_id = %(account_id)s)
             AND (%(exclude)s::uuid IS NULL OR n.id <> %(exclude)s)
             AND (other.id IS NOT NULL OR n.interpretation ? %(basis)s OR n.interpretation ? %(answer)s)
           ORDER BY n.post_time DESC, n.id LIMIT %(limit)s""",
        {"user_id": user_id, "packages": packages, "account_id": account_id, "exclude": exclude_event_id,
         "basis": BASIS_FIELD, "answer": ANSWER_FIELD, "limit": limit},
    )
    return cur.fetchall()


def arrival_signature(row: dict) -> str:
    """The wording of a stored arrival: its bank, direction and kind, without names or amounts."""
    from app.services.notification_evidence import collect_facts
    from app.services.notification_processing import source_event

    return text_signature(collect_facts(source_event(row)))


def load_choices(
    cur, user_id: str, *, institution: str, account_id: str, signature: str, exclude_event_id: str,
) -> list[tuple[str, int]]:
    """The choices for one kind of arrival, newest first, one per move however many apps reported it."""
    choices, seen = [], set()
    for row in arrival_rows(cur, user_id, account_id=account_id, institution=institution,
                            exclude_event_id=exclude_event_id):
        arrival = str(row["transaction_id"])
        if arrival in seen or arrival_signature(row) != signature:
            continue
        seen.add(arrival)
        if choice := row_choice(row):
            choices.append(choice)
        if len(choices) >= EVIDENCE_WINDOW:
            break
    return choices


def source_accounts(cur, user_id: str, receiving_account_id: str) -> dict[str, dict]:
    """Accounts a move can come from: active, liquid, without pockets of their own, and not the receiving one."""
    from app.services.ledger_mutations import LIQUID_ACCOUNT_TYPES

    cur.execute(
        """SELECT a.id, a.name, a.parent_id FROM accounts a
           WHERE a.user_id = %s AND a.is_archived = FALSE AND a.instrument_type IS NULL AND a.type = ANY(%s)
             AND a.id <> %s AND NOT EXISTS (SELECT 1 FROM accounts child WHERE child.parent_id = a.id)""",
        (user_id, sorted(LIQUID_ACCOUNT_TYPES), receiving_account_id),
    )
    return {str(row["id"]): row for row in cur.fetchall()}


def waiting_sides(cur, user_id: str, amount: int, moment: datetime) -> list[str]:
    """Accounts that already hold an unlinked outgoing side of this amount, recorded near this time."""
    cur.execute(
        """SELECT t.account_id FROM transactions t JOIN categories c ON c.id = t.category_id AND c.user_id = t.user_id
           WHERE t.user_id = %s AND t.type = 'expense' AND t.amount = %s AND t.movement_id IS NULL
             AND t.owner_split_at IS NULL AND c.system_key = 'internal_movement' AND t.date BETWEEN %s AND %s
           ORDER BY abs(extract(epoch FROM t.date - %s)), t.id LIMIT %s""",
        (user_id, amount, moment - COMPLETION_MATCH_WINDOW, moment + COMPLETION_MATCH_WINDOW, moment, OPTION_LIMIT),
    )
    return [str(row["account_id"]) for row in cur.fetchall()]


def usual_sources(cur, user_id: str) -> list[str]:
    """The accounts the owner moves money out of most, for the places the learned sources leave open."""
    cur.execute(
        """SELECT account_id FROM transactions
           WHERE user_id = %s AND type = 'expense' AND movement_id IS NOT NULL AND date >= NOW() - INTERVAL '180 days'
           GROUP BY account_id ORDER BY COUNT(*) DESC, MAX(date) DESC, account_id LIMIT 20""",
        (user_id,),
    )
    return [str(row["account_id"]) for row in cur.fetchall()]


def decide_arrival(
    cur, user_id: str, choices: list[tuple[str, int]], *, receiving_account_id: str, amount: int, moment: datetime,
) -> ArrivalSource | None:
    """What to do with an arrival, or None when it is recorded as before."""
    from app.services.ledger_mutations import get_locked_ledger_balance, lock_owned_accounts

    accounts = source_accounts(cur, user_id, receiving_account_id)
    usable = [choice for choice in choices if choice[0] in accounts or choice[0] in {REPORTED, EXTERNAL}]
    decision = decide(usable, auto_enabled=True)
    learned = [choice for choice, _weight in usable if choice in accounts]
    if decision.account_id == REPORTED:
        return ArrivalSource(WAIT) if decision.auto else None
    if not learned or (decision.account_id == EXTERNAL and decision.auto):
        return None
    waiting = [account for account in waiting_sides(cur, user_id, amount, moment) if account in accounts]
    leading = decision.account_id
    if decision.auto and settings.pocket_learning_auto_record_enabled:
        lock_owned_accounts(cur, user_id, [leading, receiving_account_id])
        # A side the owner already recorded on the source has left its balance; one elsewhere contradicts the habit.
        covered = leading in waiting or (
            not waiting and get_locked_ledger_balance(cur, user_id, leading) >= amount)
        if covered:
            return ArrivalSource(COMPLETE, leading, decision.agreeing, decision.support)
    weights: dict[str, int] = {}
    for account, weight in usable[:EVIDENCE_WINDOW]:
        if account in accounts:
            weights[account] = weights.get(account, 0) + weight
    ranked = sorted(weights, key=weights.__getitem__, reverse=True)
    options = [account for account in dict.fromkeys([*ranked, *waiting, *usual_sources(cur, user_id)])
               if account in accounts]
    if leading == EXTERNAL:
        leading = ranked[0]
    agreeing = sum(1 for account, _weight in usable[:EVIDENCE_WINDOW] if account == leading)
    return ArrivalSource(ASK, leading, agreeing, decision.support, options[:OPTION_LIMIT])


def learned_arrival(cur, event: dict, facts, *, receiving_account_id: str) -> ArrivalSource | None:
    """The learned outcome of an unpaired arrival. A failure leaves it recorded as before and is logged."""
    user_id = str(event["user_id"])
    try:
        with cur.connection.transaction():
            choices = load_choices(
                cur, user_id, institution=facts.institution, account_id=receiving_account_id,
                signature=text_signature(facts), exclude_event_id=str(event["id"]),
            )
            if not choices:
                return None
            source = decide_arrival(cur, user_id, choices, receiving_account_id=receiving_account_id,
                                    amount=facts.amount, moment=facts.timestamp)
    except Exception as error:
        # The type only: a database error can quote the amounts and ids of the statement.
        logger.error("Arrival source not learned error=%s", type(error).__name__)
        return None
    logger.info("Arrival source outcome=%s support=%d", source.outcome if source else "unchanged", len(choices))
    return source


def automatic_source(cur, user_id: str, transaction_id: str, basis: dict) -> str | None:
    """The name of the learned source of an arrival, while the move still comes from it."""
    cur.execute(
        """SELECT a.name FROM transactions arrived
           JOIN transactions other ON other.user_id = arrived.user_id AND other.movement_id = arrived.movement_id
                AND other.type = 'expense'
           JOIN accounts a ON a.id = other.account_id AND a.user_id = other.user_id
           WHERE arrived.user_id = %s AND arrived.id = %s AND other.account_id = %s""",
        (user_id, transaction_id, basis["account_id"]),
    )
    row = cur.fetchone()
    return row["name"] if row else None


def learned_arrivals(cur, user_id: str, *, limit: int) -> list[dict]:
    """Every kind of arrival with a learned source, for the owner's list of habits."""
    groups: dict[tuple[str, str, str], list[dict]] = {}
    seen = set()
    for row in arrival_rows(cur, user_id, limit=limit):
        if str(row["transaction_id"]) in seen:
            continue
        seen.add(str(row["transaction_id"]))
        institution = SUPPORTED_PACKAGES[str(row["package_name"]).strip().lower()]
        key = (institution, str(row["receiving_account_id"]), arrival_signature(row))
        groups.setdefault(key, []).append(row)
    learned = []
    for (institution, account_id, signature), rows in groups.items():
        accounts = source_accounts(cur, user_id, account_id)
        chosen = [(choice, row) for row in rows if (choice := row_choice(row))
                  and (choice[0] in accounts or choice[0] in {REPORTED, EXTERNAL})][:EVIDENCE_WINDOW]
        decision = decide([choice for choice, _row in chosen], auto_enabled=True)
        if decision.account_id not in accounts:
            continue
        learned.append({
            "institution": institution, "account_id": account_id, "signature": signature,
            "source_account_id": decision.account_id, "agreeing": decision.agreeing, "support": decision.support,
            "auto": decision.auto, "last_chosen_at": max(row["post_time"] for _choice, row in chosen),
        })
    return learned
