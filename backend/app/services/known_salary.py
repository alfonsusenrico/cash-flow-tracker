"""A monthly salary the owner has confirmed before, recorded without a question (record-known-salary).

An allowance or a bonus arrives with the same bank wording as the salary, so the wording alone proves nothing.
The source, the account, the amount and the time since the last salary must all fit; otherwise the owner is
asked, and the question says what differs. Deterministic, no model.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from zoneinfo import ZoneInfo

from app.core.config import settings
from app.i18n import t
from app.services.arrival_sources import arrival_signature
from app.services.habits import habit_account
from app.services.merchant_memory import institution_packages
from app.services.report_windows import short_local_date
from app.services.salary_receipts import BASIS_FIELD, DOUBT_FIELD, candidates, has_explicit_salary_marker, receipts

logger = logging.getLogger(__name__)

MIN_RECEIPTS = 2
AMOUNT_TOLERANCE_PERCENT = 10
MIN_DAYS_BETWEEN = 20
KNOWN, OTHER_AMOUNT, ALREADY_RECORDED = "known", "other_amount", "already_recorded"


@dataclass(frozen=True)
class SalaryReceipt:
    """A confirmed salary that arrived with the same wording, bank and account."""

    amount: int
    day: date
    category_id: str
    name: str | None
    merchant: str | None


@dataclass(frozen=True)
class KnownSalary:
    """What the confirmed salaries say about an arrival: record it, or ask and say what differs."""

    outcome: str
    account_id: str
    latest: SalaryReceipt
    receipts: int
    recorded_on: date | None = None

    def evidence(self) -> dict:
        """What the event keeps: why it was recorded as salary, or why the owner is asked."""
        if self.outcome == KNOWN:
            return {BASIS_FIELD: {"receipts": self.receipts, "category_id": self.latest.category_id}}
        return {DOUBT_FIELD: self.outcome}

    def question(self, language: str) -> tuple[str, dict]:
        """The message key of the question and the parameters that say what differs."""
        if self.outcome == ALREADY_RECORDED:
            return "questions.purpose.income_salary_recorded", {"date": short_local_date(language, self.recorded_on)}
        return "questions.purpose.income_salary_amount", {}


def decide_salary(
    alike: list[SalaryReceipt], salary_days: list[date], *, account_id: str, amount: int, day: date,
) -> KnownSalary | None:
    """The decision for an arrival; None when it is asked about as any other (design D1–D3).

    `alike` are the confirmed salaries with the same wording, newest first. `salary_days` are the days of every
    recorded salary, also those not confirmed yet, so two arrivals in a row are never both recorded.
    """
    if len(alike) < MIN_RECEIPTS:
        return None
    latest = alike[0]
    near = [other for other in salary_days if abs((day - other).days) < MIN_DAYS_BETWEEN]
    if abs(amount - latest.amount) * 100 > latest.amount * AMOUNT_TOLERANCE_PERCENT:
        return KnownSalary(OTHER_AMOUNT, account_id, latest, len(alike))
    if near:
        return KnownSalary(ALREADY_RECORDED, account_id, latest, len(alike), max(near))
    if day < max(salary_days):
        return None
    return KnownSalary(KNOWN, account_id, latest, len(alike))


def local_day(moment: datetime) -> date:
    return moment.astimezone(ZoneInfo(settings.tz)).date()


def alike_receipts(cur, user_id: str, rows: list[dict], *, account_id: str, institution: str, signature: str) -> list[SalaryReceipt]:
    """The confirmed salaries among `rows` whose notification had this bank, account and wording, newest first."""
    cur.execute(
        """SELECT n.*, t.category_id AS receipt_category_id
           FROM notification_events n
           JOIN transactions t ON t.user_id = n.user_id AND t.id = n.transaction_id
           JOIN categories c ON c.id = t.category_id AND c.user_id = t.user_id
                AND c.kind = 'income' AND c.is_archived = FALSE
           WHERE n.user_id = %s AND n.transaction_id = ANY(%s::uuid[]) AND t.account_id = %s
             AND lower(n.package_name) = ANY(%s)""",
        (user_id, [str(row["id"]) for row in rows], account_id, institution_packages(institution)),
    )
    categories = {str(event["transaction_id"]): str(event["receipt_category_id"])
                  for event in cur.fetchall() if arrival_signature(event) == signature}
    return [SalaryReceipt(amount=int(row["amount"]), day=local_day(row["date"]), category_id=categories[str(row["id"])],
                          name=row["name"], merchant=row["merchant"])
            for row in rows if str(row["id"]) in categories]


def evaluate_salary(cur, user_id: str, facts, context: dict) -> KnownSalary | None:
    """The salary decision for a notification. A failure leaves it asked about as before and is logged."""
    if facts.direction != "income" or not has_explicit_salary_marker(None, facts.parsed.category_hint):
        return None
    account = habit_account(facts, context, direction="income")
    if account is None:
        return None
    account_id = str(account["id"])
    try:
        with cur.connection.transaction():
            # Only rows of the source the owner confirmed: a row the cycle detection would not recognise
            # starts no cycle, so it must not be recorded silently either.
            salaries = [row for row in candidates(cur.connection, user_id)
                        if row["clear"] and not row["rejected"]]
            if not salaries:
                return None
            alike = alike_receipts(
                cur, user_id, [row for row in salaries if row["confirmed"]], account_id=account_id,
                institution=facts.institution, signature=context["_classification_key"]["text_signature"],
            )
            days = [local_day(row["date"]) for row in [*salaries, *receipts(cur.connection, user_id)]]
    except Exception as error:
        # The type only: a database error can quote the amounts and ids of the statement.
        logger.error("Known salary not read error=%s", type(error).__name__)
        return None
    salary = decide_salary(alike, days, account_id=account_id, amount=facts.amount, day=local_day(facts.timestamp))
    logger.info("Known salary outcome=%s receipts=%d", salary.outcome if salary else "unchanged", len(alike))
    return salary


def salary_applies(context: dict) -> bool:
    """A known salary records this arrival without the model, the way a habit does."""
    salary = context.get("_salary")
    return bool(salary and salary.outcome == KNOWN and settings.habit_auto_record_enabled)


def salary_doubt(context: dict, account_id: str) -> KnownSalary | None:
    """A salary-worded arrival on this account that differs from the monthly salary."""
    salary = context.get("_salary")
    return salary if salary and salary.outcome != KNOWN and salary.account_id == account_id else None


def salary_explanation(language: str, category_name: str | None, basis: dict) -> dict:
    """What the phone shows on a salary that was recorded by itself."""
    return {"label": t(language, "labels.salary.recorded", category=category_name or t(language, "labels.fallback.other")),
            "basis": t(language, "reasons.salary.basis", count=basis["receipts"])}
