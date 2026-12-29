"""Who has paid the owner back for a shared bill (split-bill D7). Only for bills the owner paid.

Arriving transactions are only suggested. Accepting one links it to the bill's expense through the same functions
as linking by hand, in the caller's database transaction.
"""

from __future__ import annotations

import re
from datetime import datetime, time, timedelta
from zoneinfo import ZoneInfo

from app.core.config import settings
from app.errors import ErrorCode, api_error
from app.services.classification_gaps import lock_owner
from app.services.merchant_memory import record_owner_corrections, snapshot_rows
from app.services.provenance import OWNER_EDIT_ASSIGNMENTS, owner_provenance
from app.services.reimbursement_links import links_touching, remove_links, set_links
from app.services.split_bills import is_paid, load_bill, lock_bill, owing_members
from app.services.system_categories import reportable_key_sql

REPAYMENT_DAYS = 60
# A named transfer may be rounded by the friend, such as Rp 50.000 for Rp 48.500.
NAMED_TOLERANCE = 0.1
SUGGESTION_LIMIT = 3
CANDIDATE_LIMIT = 300
EXPENSE_WINDOW_DAYS = 3
EXPENSE_LIMIT = 5
_WORD = re.compile(r"[^\W\d_]{3,}")


def _bill_day(bill: dict) -> datetime:
    return datetime.combine(bill["bill_date"], time.min, ZoneInfo(settings.tz))


def _row_view(row: dict) -> dict:
    return {"id": str(row["id"]), "name": row["name"] or row["merchant"], "amount": int(row["amount"]),
            "date": row["date"].isoformat()}


def expense_options(cur, user_id: str, bill: dict) -> list[dict]:
    """The owner's expenses of the same amount around the bill's date."""
    if not bill["payer_is_self"] or bill["split"].total <= 0:
        return []
    day = _bill_day(bill)
    cur.execute(
        f"""SELECT t.id, t.name, t.merchant, t.amount, t.date FROM transactions t JOIN categories c ON c.id = t.category_id
            WHERE t.user_id = %s AND t.type = 'expense' AND t.movement_id IS NULL AND t.amount = %s
              AND t.date >= %s AND t.date < %s AND COALESCE(c.is_excluded_from_budget, FALSE) = FALSE
              AND {reportable_key_sql("c")}
            ORDER BY ABS(EXTRACT(EPOCH FROM t.date - %s)), t.id LIMIT %s""",
        (user_id, bill["split"].total, day - timedelta(days=EXPENSE_WINDOW_DAYS), day + timedelta(days=EXPENSE_WINDOW_DAYS + 1),
         day, EXPENSE_LIMIT),
    )
    return [_row_view(row) for row in cur.fetchall()]


def _candidates(cur, user_id: str, bill: dict, transaction_id: str | None = None) -> list[dict]:
    """Money that came in since the bill and repays nobody yet, newest first; own transfers are left out."""
    day = _bill_day(bill)
    cur.execute(
        f"""SELECT t.id, t.name, t.merchant, t.amount, t.date FROM transactions t
            LEFT JOIN categories c ON c.id = t.category_id
            WHERE t.user_id = %s AND t.type = 'income' AND t.movement_id IS NULL AND {reportable_key_sql("c")}
              AND t.date >= %s AND t.date < %s AND (%s::uuid IS NULL OR t.id = %s)
              AND NOT EXISTS (SELECT 1 FROM split_bill_members m WHERE m.repayment_id = t.id)
            ORDER BY t.date DESC, t.id LIMIT %s""",
        (user_id, day, day + timedelta(days=REPAYMENT_DAYS + 1), transaction_id, transaction_id, CANDIDATE_LIMIT),
    )
    return cur.fetchall()


def suggestions(cur, user_id: str, bill: dict) -> dict[str, list[dict]]:
    """Per unpaid person, transfers of exactly their share, or near it when the transfer names them."""
    if not bill["payer_is_self"] or bill["split"].problems:
        return {}
    waiting = [row for row in owing_members(bill) if not is_paid(row)]
    candidates = _candidates(cur, user_id, bill) if waiting else []
    found = {}
    for member in waiting:
        share = bill["split"].shares[str(member["person_id"])].total
        words = {word.casefold() for word in _WORD.findall(member["name"])}
        matches = []
        for row in candidates:
            named = bool(words & {word.casefold() for word in _WORD.findall(f"{row['merchant'] or ''} {row['name'] or ''}")})
            exact = int(row["amount"]) == share
            if exact or (named and abs(int(row["amount"]) - share) <= share * NAMED_TOLERANCE):
                matches.append(((not named, not exact), row))
        matches.sort(key=lambda item: item[0])
        if matches:
            found[str(member["person_id"])] = [_row_view(row) for _, row in matches[:SUGGESTION_LIMIT]]
    return found


def _tracked_member(cur, user_id: str, bill_id: str, person_id: str) -> tuple[dict, dict]:
    lock_owner(cur, user_id)
    lock_bill(cur, user_id, bill_id)
    bill = load_bill(cur, user_id, bill_id)
    if not bill["payer_is_self"] or bill["split"].problems:
        raise api_error(409, ErrorCode.SPLIT_BILL_NOT_TRACKED)
    member = next((row for row in bill["members"] if str(row["person_id"]) == person_id), None)
    if member is None:
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
    return bill, member


def mark_paid(cur, user_id: str, bill_id: str, person_id: str, transaction_id: str | None) -> None:
    """Mark by hand, or by the arriving transaction the owner accepted."""
    bill, member = _tracked_member(cur, user_id, bill_id, person_id)
    if is_paid(member):
        raise api_error(409, ErrorCode.SPLIT_BILL_MEMBER_PAID)
    if person_id not in {str(row["person_id"]) for row in owing_members(bill)}:
        raise api_error(409, ErrorCode.SPLIT_BILL_NOT_TRACKED)
    share = bill["split"].shares[person_id].total
    if transaction_id is None:
        cur.execute(
            """UPDATE split_bill_members SET paid_by_hand_at = NOW(), paid_share = %s
               WHERE bill_id = %s AND person_id = %s""", (share, bill_id, person_id))
        return
    if not _candidates(cur, user_id, bill, transaction_id):
        raise api_error(422, ErrorCode.SPLIT_BILL_REPAYMENT_INVALID)
    linked = bool(bill["expense_id"]) and _link(cur, user_id, transaction_id, str(bill["expense_id"]))
    cur.execute(
        """UPDATE split_bill_members SET repayment_id = %s, repayment_linked = %s, paid_share = %s
           WHERE bill_id = %s AND person_id = %s""", (transaction_id, linked, share, bill_id, person_id))


def _link(cur, user_id: str, transaction_id: str, expense_id: str) -> bool:
    """File the transfer as a reimbursement of the bill's expense; one that already repays something is left alone."""
    _, expenses = links_touching(cur, user_id, transaction_id)
    if expenses:
        return False
    cur.execute(
        """SELECT COALESCE(c.offsets_spending, FALSE) AS offsets FROM transactions t
           LEFT JOIN categories c ON c.id = t.category_id WHERE t.user_id = %s AND t.id = %s""",
        (user_id, transaction_id),
    )
    if not cur.fetchone()["offsets"]:
        cur.execute(
            """SELECT id FROM categories WHERE user_id = %s AND kind = 'income' AND offsets_spending AND is_archived = FALSE
               ORDER BY created_at, id LIMIT 1""", (user_id,))
        category = cur.fetchone()
        if not category:
            raise api_error(422, ErrorCode.SPLIT_BILL_REPAYMENT_INVALID)
        before = snapshot_rows(cur, user_id, [transaction_id])
        cur.execute(
            f"""UPDATE transactions SET category_id = %s, review_status = 'reviewed', updated_at = NOW(),
                    {OWNER_EDIT_ASSIGNMENTS} WHERE user_id = %s AND id = %s""",
            (category["id"], user_id, transaction_id),
        )
        record_owner_corrections(cur, user_id, before)
    set_links(cur, user_id, transaction_id, [expense_id], None, owner_provenance("reviewed").columns())
    return True


def unmark_paid(cur, user_id: str, bill_id: str, person_id: str) -> None:
    """Back to unpaid; the link this bill made goes, the transaction keeps its category."""
    bill, member = _tracked_member(cur, user_id, bill_id, person_id)
    if member["repayment_id"] and member["repayment_linked"]:
        _, expenses = links_touching(cur, user_id, str(member["repayment_id"]))
        if expenses == {str(bill["expense_id"])}:
            remove_links(cur, user_id, str(member["repayment_id"]))
    cur.execute(
        """UPDATE split_bill_members SET paid_by_hand_at = NULL, repayment_id = NULL, repayment_linked = FALSE, paid_share = NULL
           WHERE bill_id = %s AND person_id = %s""", (bill_id, person_id))
