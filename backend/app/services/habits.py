"""Habits learned from the owner's own answers to merchant-less payments (learn-habits-to-ask-less).

Deterministic statistics, no model: the owner's labelled examples for one habit key decide whether a
payment is recorded without a question, and otherwise which suggestion comes first.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime

from app.i18n import t

# Approved thresholds (owner 2026-10-31): record automatically from 3 labelled payments when at least
# 90% of their weight agrees on one category and pillar.
MIN_SUPPORT = 3
MIN_AGREEMENT = 0.9
# An amount is near a labelled one within ±25%, measured as a ratio so that Rp 40.000 against Rp 50.000
# and Rp 400.000 against Rp 500.000 are equally close. Near labels decide before the rest of the key.
AMOUNT_RATIO_NUMERATOR, AMOUNT_RATIO_DENOMINATOR = 5, 4
# Labels of any amount record up to twice the largest confirmed one (ask-less-and-keep-names D1).
AMOUNT_LIMIT_FACTOR = 2
# Only the latest labelled payments of a key count, so a changed habit is learned (design D5).
EVIDENCE_WINDOW = 10
# Labels read per key, so that near amounts are still found among many other ones.
LABEL_READ_LIMIT = 200
ANSWER_WEIGHT = 1
# An owner correction overrides a recorded value, so it counts double (design D4).
CORRECTION_WEIGHT = 2
HOUR_TOLERANCE = 2
EVIDENCE_KINDS = ("purpose_answer", "correction", "capture")


@dataclass(frozen=True)
class Label:
    """One owner-labelled payment of a habit key, the latest label of its transaction."""

    transaction_id: str
    kind: str
    category_id: str
    kakeibo: str | None
    name: str | None
    merchant: str | None
    amount: int
    weekday: int | None
    hour: int | None
    created_at: datetime

    @property
    def weight(self) -> int:
        return CORRECTION_WEIGHT if self.kind == "correction" else ANSWER_WEIGHT

    @property
    def classification(self) -> tuple[str, str | None]:
        return (self.category_id, self.kakeibo)


@dataclass(frozen=True)
class HabitDecision:
    category_id: str
    kakeibo: str | None
    name: str | None
    merchant: str | None
    support: int
    agreeing: int
    agreement: float
    # The labels agree by the required share, whether or not there are enough of them yet.
    agrees: bool
    auto: bool
    # The largest confirmed amount of the leading classification.
    largest_amount: int

    @property
    def amount_limit(self) -> int:
        return AMOUNT_LIMIT_FACTOR * self.largest_amount

    @property
    def classification(self) -> tuple[str, str | None]:
        return (self.category_id, self.kakeibo)

    def basis(self) -> dict:
        """What is stored with a habit-recorded payment and shown as its explanation."""
        return {"category_id": self.category_id, "kakeibo": self.kakeibo, "support": self.support,
                "agreeing": self.agreeing, "agreement": round(self.agreement, 4)}


def within_band(amount: int, labelled: int) -> bool:
    if amount <= 0 or labelled <= 0:
        return False
    return (AMOUNT_RATIO_DENOMINATOR * labelled <= AMOUNT_RATIO_NUMERATOR * amount
            and AMOUNT_RATIO_DENOMINATOR * amount <= AMOUNT_RATIO_NUMERATOR * labelled)


def hour_distance(left: int, right: int) -> int:
    difference = abs(left - right) % 24
    return min(difference, 24 - difference)


def time_fit(label: Label, weekday: int | None, hour: int | None) -> int:
    score = 0
    if hour is not None and label.hour is not None and hour_distance(hour, label.hour) <= HOUR_TOLERANCE:
        score += 1
    if weekday is not None and label.weekday == weekday:
        score += 1
    return score


def latest_labels(labels: list[Label], *, window: int = EVIDENCE_WINDOW) -> list[Label]:
    """The newest label per transaction, then the newest `window` transactions.

    A later correction of a transaction replaces its earlier answer: one payment is one example.
    """
    newest: dict[str, Label] = {}
    for label in sorted(labels, key=lambda item: item.created_at, reverse=True):
        newest.setdefault(label.transaction_id, label)
    ordered = sorted(newest.values(), key=lambda item: item.created_at, reverse=True)
    return ordered[:window]


def settled_text(labels: list[Label], field: str) -> str | None:
    """The wording the labels agree on by the same share as a category, else None (ask-less-and-keep-names D3).

    A name that was right once is not repeated on another payment.
    """
    weights: dict[str, int] = {}
    newest: dict[str, str] = {}
    for label in sorted(labels, key=lambda item: item.created_at, reverse=True):
        wording = " ".join((getattr(label, field) or "").split())
        weights[wording.casefold()] = weights.get(wording.casefold(), 0) + label.weight
        newest.setdefault(wording.casefold(), wording)
    if not weights:
        return None
    leading = max(weights, key=weights.__getitem__)
    if not leading or not reaches_agreement(weights[leading], sum(weights.values())):
        return None
    return newest[leading]


def reaches_agreement(part: int, whole: int) -> bool:
    # Integer comparison: 9 of 10 must pass exactly at the threshold.
    return 10 * part >= round(10 * MIN_AGREEMENT) * whole


def decide(
    labels: list[Label], *, weekday: int | None, hour: int | None, auto_enabled: bool,
    window: int = EVIDENCE_WINDOW,
) -> HabitDecision | None:
    """The habit of a key from its owner labels, or None without any label.

    Agreement is the weight of the leading category and pillar over the total weight. Time of day and
    weekday never change the agreement; they only break ties.
    """
    evidence = latest_labels(labels, window=window)
    if not evidence:
        return None
    groups: dict[tuple[str, str | None], list[Label]] = {}
    for label in evidence:
        groups.setdefault(label.classification, []).append(label)

    def rank(members: list[Label]) -> tuple:
        return (sum(item.weight for item in members), sum(time_fit(item, weekday, hour) for item in members),
                max(item.created_at for item in members))

    leading = max(groups.values(), key=rank)
    total_weight = sum(item.weight for item in evidence)
    leading_weight = sum(item.weight for item in leading)
    support = len(evidence)
    category_id, kakeibo = leading[0].classification
    agrees = reaches_agreement(leading_weight, total_weight)
    return HabitDecision(
        category_id=category_id, kakeibo=kakeibo, name=settled_text(leading, "name"),
        merchant=settled_text(leading, "merchant"), support=support, agreeing=len(leading),
        agreement=leading_weight / total_weight, agrees=agrees,
        auto=auto_enabled and support >= MIN_SUPPORT and agrees,
        largest_amount=max(item.amount for item in leading),
    )


def decide_for_amount(
    labels: list[Label], amount: int, *, weekday: int | None, hour: int | None, auto_enabled: bool,
    window: int = EVIDENCE_WINDOW,
) -> HabitDecision | None:
    """The habit for one payment: near amounts first, then the key's labels of any amount (D1).

    A near label that contradicts the key keeps the question, because it is the closer example.
    """
    options = {"weekday": weekday, "hour": hour, "auto_enabled": auto_enabled, "window": window}
    near_labels = [label for label in labels if within_band(amount, label.amount)]
    near = decide(near_labels, **options)
    if near is not None and near.auto:
        return near
    overall = decide(labels, **options)
    if overall is None:
        return None
    if any(label.classification != overall.classification for label in latest_labels(near_labels, window=window)):
        return near
    if amount > overall.amount_limit:
        return replace(overall, auto=False)
    return overall


# --- Evidence and evaluation ------------------------------------------------------------------


def trusted_label_sql(alias: str = "f") -> str:
    """Whether a feedback row is the owner's own label (design D1).

    Corrections are always owner edits. A purpose answer counts only when it classified the row (a text
    answer the normaliser could not classify keeps the earlier automatic category). A capture counts
    only when the owner classified it. Rows written before V39 carry no review state: a purpose answer
    then counts when its event recorded the same reply as reviewed, and an older capture never counts.
    """
    return f"""CASE {alias}.kind
        WHEN 'correction' THEN TRUE
        WHEN 'purpose_answer' THEN COALESCE(
            {alias}.after_review_status = 'reviewed',
            (answered.interpretation -> 'purpose_answer' ->> 'reply_id') = {alias}.reply_id::text
            AND answered.interpretation -> 'purpose_answer' ->> 'review_status' = 'reviewed',
            FALSE)
        WHEN 'capture' THEN COALESCE({alias}.after_classified_by = 'owner', FALSE)
        ELSE FALSE END"""


def load_labels(cur, user_id: str, *, institution: str, signature: str, account_id: str) -> list[Label]:
    """The owner's latest labels of a habit key at any amount, newest first.

    Every feedback row of a transaction is read so that its latest one decides; a later row that is not an
    owner label (an accepted history suggestion, an unclassified answer) leaves the transaction out.
    """
    from app.services.merchant_memory import live_feedback_sql
    from app.services.system_categories import reportable_key_sql

    cur.execute(
        f"""
        WITH keyed AS (
            SELECT DISTINCT transaction_id FROM classification_feedback
            WHERE user_id = %(user_id)s AND transaction_id IS NOT NULL AND account_id = %(account_id)s
              AND text_signature = %(signature)s AND institution = %(institution)s
        ), latest AS (
            SELECT DISTINCT ON (f.transaction_id) f.*
            FROM classification_feedback f JOIN keyed ON keyed.transaction_id = f.transaction_id
            -- An undone label and the undo row are left out before the latest one is chosen, so the
            -- transaction's earlier live label counts again.
            WHERE f.user_id = %(user_id)s AND {live_feedback_sql("f")}
            ORDER BY f.transaction_id, f.created_at DESC, f.id DESC
        )
        SELECT f.transaction_id, f.kind, f.after_category_id, f.after_kakeibo_type, f.after_notes,
               f.after_merchant, f.amount, f.local_weekday, f.local_hour, f.created_at
        FROM latest f
        JOIN categories c ON c.id = f.after_category_id AND c.user_id = f.user_id
             AND c.kind = 'expense' AND c.is_archived = FALSE AND {reportable_key_sql("c")}
        LEFT JOIN notification_events answered
             ON f.kind = 'purpose_answer' AND answered.user_id = f.user_id AND answered.id = f.event_id
        WHERE f.kind = ANY(%(kinds)s) AND f.after_type = 'expense' AND f.account_id = %(account_id)s
          AND f.text_signature = %(signature)s AND f.institution = %(institution)s
          AND {trusted_label_sql()}
        ORDER BY f.created_at DESC, f.id DESC
        LIMIT %(limit)s
        """,
        {"user_id": user_id, "account_id": account_id, "signature": signature, "institution": institution,
         "kinds": list(EVIDENCE_KINDS), "limit": LABEL_READ_LIMIT},
    )
    return [Label(
        transaction_id=str(row["transaction_id"]), kind=row["kind"], category_id=str(row["after_category_id"]),
        kakeibo=row["after_kakeibo_type"], name=row["after_notes"], merchant=row["after_merchant"],
        amount=int(row["amount"]), weekday=row["local_weekday"], hour=row["local_hour"], created_at=row["created_at"],
    ) for row in cur.fetchall()]


def habit_account(facts, context: dict, *, direction: str = "expense") -> dict | None:
    """The observed account of a merchant-less payment that the owner's answers may classify, else None (design D6).

    The other direction, movements, own-account and transfer-shaped payments, payments naming the owner and payments
    whose account still needs the model or the owner are never habit candidates.
    """
    from app.services.notification_evidence import EvidenceError
    from app.services.notification_resolution import observed_endpoint, transfer_signature

    key = context.get("_classification_key")
    endpoint_facts = context.get("facts") or {}
    if (not key or not key.get("merchant_less") or facts.status != "candidate" or facts.direction != direction
            or not facts.amount or facts.parsed.own_account_transfer or facts.parsed.rdn_deposit
            or context.get("self_identity_detected") or endpoint_facts.get("counterparty_is_owner")
            or endpoint_facts.get("unresolved_names") or endpoint_facts.get("mapping_error")
            or not key.get("institution") or not key.get("text_signature")):
        return None
    try:
        account = observed_endpoint(facts, context["accounts"])
    except EvidenceError:
        return None
    if transfer_signature(facts, context, str(account["id"]))["transfer"]:
        return None
    return account


def evaluate_habit(cur, user_id: str, facts, context: dict) -> dict | None:
    """The habit decision for a notification, stored in the context as `_habit`."""
    from app.core.config import settings
    from app.services.merchant_memory import local_time_features

    account = habit_account(facts, context)
    if account is None:
        return None
    key = context["_classification_key"]
    labels = load_labels(cur, user_id, institution=key["institution"], signature=key["text_signature"],
                         account_id=str(account["id"]))
    weekday, hour = local_time_features(facts.timestamp)
    decision = decide_for_amount(labels, facts.amount, weekday=weekday, hour=hour,
                                 auto_enabled=settings.habit_auto_record_enabled)
    if decision is None:
        return None
    return {"decision": decision, "account_id": str(account["id"])}


def habit_applies(context: dict) -> bool:
    """A habit records this payment without the model, the way an owner memory hit does."""
    habit = context.get("_habit")
    return bool(habit and habit["decision"].auto)


def basis_text(language: str, agreeing: int, support: int) -> str:
    return t(language, "reasons.habit.basis", agreeing=agreeing, support=support)


def habit_label(language: str, category_name: str | None) -> str:
    if category_name:
        return t(language, "labels.habit.recorded", category=category_name)
    return t(language, "labels.habit.recorded_bare")


def guess_label(language: str, category_name: str) -> dict:
    """ "Sepertinya <kategori>?" with its code and parameters (D5)."""
    params = {"category": category_name}
    return {"text": t(language, "questions.habit.guess", **params), "code": "questions.habit.guess", "params": params}
