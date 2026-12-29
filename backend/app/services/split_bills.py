"""Shared bills: stored whole with a version, and never touching the ledger (split-bill D1, D2)."""

from __future__ import annotations

from datetime import date
from typing import Any

from psycopg.types.json import Jsonb

from app.errors import ErrorCode, api_error
from app.i18n import account_language
from app.services.split_bill_photos import photo_rows
from app.services.split_people import clean_payments, clean_text, ensure_self
from app.services.split_shares import Charge, Line, Split, split_bill
from app.services.system_categories import reportable_key_sql

LIST_LIMIT = 200


def create_bill(cur, user_id: str, today: date) -> str:
    """A new bill starts with the owner as payer and first person, which is right most of the time."""
    ensure_self(cur, user_id)
    cur.execute(
        """INSERT INTO split_bills (user_id, bill_date, message_language, payer_person_id, payer_name, payments)
           SELECT user_id, %s, %s, id, name, payments FROM split_people WHERE user_id = %s AND is_self
           RETURNING id, payer_person_id, payer_name""",
        (today, account_language(cur, user_id)[0], user_id),
    )
    bill = cur.fetchone()
    cur.execute(
        "INSERT INTO split_bill_members (user_id, bill_id, person_id, position, name) VALUES (%s, %s, %s, 0, %s)",
        (user_id, bill["id"], bill["payer_person_id"], bill["payer_name"]),
    )
    return str(bill["id"])


def recent_people(cur, user_id: str) -> list[str]:
    """Who shared the last bill that had anyone besides the owner, offered as one tap on the next."""
    cur.execute(
        """SELECT m.person_id FROM split_bill_members m JOIN split_people p ON p.id = m.person_id
           WHERE p.archived_at IS NULL AND m.bill_id = (
               SELECT b.id FROM split_bills b WHERE b.user_id = %s AND EXISTS (
                   SELECT 1 FROM split_bill_members other JOIN split_people q ON q.id = other.person_id
                   WHERE other.bill_id = b.id AND NOT q.is_self AND q.archived_at IS NULL)
               ORDER BY b.created_at DESC, b.id LIMIT 1)
           ORDER BY m.position""",
        (user_id,),
    )
    return [str(row["person_id"]) for row in cur.fetchall()]


def lock_bill(cur, user_id: str, bill_id: str) -> dict:
    cur.execute("SELECT * FROM split_bills WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, bill_id))
    row = cur.fetchone()
    if not row:
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
    return row


def load_bills(cur, user_id: str, bill_id: str | None = None) -> list[dict]:
    """Bills with their parts and computed split, newest first."""
    cur.execute(
        """SELECT b.*, p.phone AS payer_phone, COALESCE(p.is_self, FALSE) AS payer_is_self,
                  e.name AS expense_name, e.merchant AS expense_merchant, e.amount AS expense_amount, e.date AS expense_date
           FROM split_bills b LEFT JOIN split_people p ON p.id = b.payer_person_id
           LEFT JOIN transactions e ON e.user_id = b.user_id AND e.id = b.expense_id
           WHERE b.user_id = %s AND (%s::uuid IS NULL OR b.id = %s)
           ORDER BY b.bill_date DESC, b.created_at DESC, b.id LIMIT %s""",
        (user_id, bill_id, bill_id, LIST_LIMIT),
    )
    bills = [{**row, "members": [], "lines": [], "charges": []} for row in cur.fetchall()]
    if not bills:
        return []
    by_id = {row["id"]: row for row in bills}
    ids = list(by_id)
    cur.execute(
        """SELECT m.*, p.phone, p.is_self, t.date AS repaid_at, t.amount AS repaid_amount
           FROM split_bill_members m JOIN split_people p ON p.id = m.person_id
           LEFT JOIN transactions t ON t.user_id = m.user_id AND t.id = m.repayment_id
           WHERE m.bill_id = ANY(%s) ORDER BY m.bill_id, m.position""", (ids,))
    for row in cur.fetchall():
        by_id[row["bill_id"]]["members"].append(row)
    cur.execute("SELECT * FROM split_bill_lines WHERE bill_id = ANY(%s) ORDER BY bill_id, position", (ids,))
    lines = {}
    for row in cur.fetchall():
        lines[row["bill_id"], row["position"]] = line = {**row, "weights": {}}
        by_id[row["bill_id"]]["lines"].append(line)
    cur.execute("SELECT * FROM split_line_shares WHERE bill_id = ANY(%s) ORDER BY person_id", (ids,))
    for row in cur.fetchall():
        lines[row["bill_id"], row["line_position"]]["weights"][str(row["person_id"])] = row["weight"]
    cur.execute("SELECT * FROM split_bill_charges WHERE bill_id = ANY(%s) ORDER BY bill_id, position", (ids,))
    for row in cur.fetchall():
        by_id[row["bill_id"]]["charges"].append(row)
    for bill in bills:
        bill["split"] = bill_split(bill)
    return bills


def load_bill(cur, user_id: str, bill_id: str) -> dict:
    bills = load_bills(cur, user_id, bill_id)
    if not bills:
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
    return bills[0]


def bill_split(bill: dict) -> Split:
    return split_bill(
        bill["total"], str(bill["payer_person_id"]) if bill["payer_person_id"] else None,
        [str(row["person_id"]) for row in bill["members"]],
        [Line(int(row["amount"]), row["weights"]) for row in bill["lines"]],
        [Charge(int(row["amount"]), row["spread"], row["included"]) for row in bill["charges"]],
    )


def is_paid(member: dict) -> bool:
    return bool(member["paid_by_hand_at"] or member["repayment_id"])


def still_owed(bill: dict, member: dict) -> int:
    """The share, less what it was when it was marked as paid: the bill can change after that."""
    share = bill["split"].shares[str(member["person_id"])].total
    return max(0, share - int(member["paid_share"])) if is_paid(member) else share


def owing_members(bill: dict) -> list[dict]:
    """The people who owe the payer something."""
    return [row for row in bill["members"]
            if row["person_id"] != bill["payer_person_id"]
            and (share := bill["split"].shares.get(str(row["person_id"]))) and share.total > 0]


def progress(bill: dict) -> dict | None:
    """Repayments are followed only when the owner paid (split-bill D7)."""
    if not bill["payer_is_self"] or bill["split"].problems:
        return None
    owing = owing_members(bill)
    unpaid = [row for row in owing if not is_paid(row)]
    return {"people": len(owing), "paid": len(owing) - len(unpaid),
            "remaining": sum(still_owed(bill, row) for row in owing)}


def bill_summary(bill: dict) -> dict:
    return {
        "id": str(bill["id"]), "title": bill["title"], "bill_date": bill["bill_date"].isoformat(),
        "total": bill["split"].total, "printed_total": bill["total"], "payer_name": bill["payer_name"], "payer_is_self": bill["payer_is_self"],
        "people": len(bill["members"]), "ready": not bill["split"].problems, "progress": progress(bill),
    }


def bill_view(cur, user_id: str, bill: dict) -> dict:
    split: Split = bill["split"]
    return {
        **bill_summary(bill),
        "version": bill["version"], "message_language": bill["message_language"],
        "payer_person_id": str(bill["payer_person_id"]) if bill["payer_person_id"] else None,
        "payments": bill["payments"],
        "expense": {
            "id": str(bill["expense_id"]), "name": bill["expense_name"] or bill["expense_merchant"],
            "amount": int(bill["expense_amount"]), "date": bill["expense_date"].isoformat(),
        } if bill["expense_id"] else None,
        "photos": [{"id": str(row["id"])} for row in photo_rows(cur, user_id, str(bill["id"]))],
        "problems": list(split.problems), "difference": split.difference,
        "lines": [
            {"name": row["name"], "quantity": float(row["quantity"]), "amount": int(row["amount"]),
             "shares": [{"person_id": person, "weight": weight} for person, weight in row["weights"].items()]}
            for row in bill["lines"]
        ],
        "charges": [
            {name: row[name] for name in ("kind", "label", "amount", "spread", "included")} for row in bill["charges"]
        ],
        "members": [
            {
                "person_id": str(row["person_id"]), "name": row["name"], "is_self": row["is_self"],
                "has_phone": bool(row["phone"]),
                "share": split.shares[str(row["person_id"])].total if split.shares else None,
                "opened_at": row["message_opened_at"].isoformat() if row["message_opened_at"] else None,
                "paid": is_paid(row), "paid_by": "transaction" if row["repayment_id"] else "hand" if is_paid(row) else None,
                "paid_share": int(row["paid_share"]) if is_paid(row) else None,
            }
            for row in bill["members"]
        ],
    }


def insert_content(cur, bill_id: str, lines: list[dict], charges: list[dict]) -> None:
    """Replace a bill's lines, their people and its charges."""
    cur.execute("DELETE FROM split_bill_lines WHERE bill_id = %s", (bill_id,))
    cur.execute("DELETE FROM split_bill_charges WHERE bill_id = %s", (bill_id,))
    cur.executemany(
        "INSERT INTO split_bill_lines (bill_id, position, name, quantity, amount) VALUES (%s, %s, %s, %s, %s)",
        [(bill_id, index, line["name"], line["quantity"], line["amount"]) for index, line in enumerate(lines)],
    )
    cur.executemany(
        "INSERT INTO split_line_shares (bill_id, line_position, person_id, weight) VALUES (%s, %s, %s, %s)",
        [(bill_id, index, person, weight) for index, line in enumerate(lines)
         for person, weight in line.get("weights", {}).items()],
    )
    cur.executemany(
        """INSERT INTO split_bill_charges (bill_id, position, kind, label, amount, spread, included)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        [(bill_id, index, row["kind"], row["label"], row["amount"], row["spread"], row["included"])
         for index, row in enumerate(charges)],
    )


def store_reading(cur, user_id: str, bill_id: str, version: int, content: dict, printed_date: date | None) -> bool:
    """Put what was read into the bill; False when the bill was saved or deleted while the photos were read."""
    cur.execute(
        """UPDATE split_bills SET total = %s, title = CASE WHEN title = '' THEN %s ELSE title END,
               bill_date = COALESCE(%s, bill_date), version = version + 1, updated_at = NOW()
           WHERE user_id = %s AND id = %s AND version = %s RETURNING id""",
        (content["total"], content["title"], printed_date, user_id, bill_id, version),
    )
    if not cur.fetchone():
        return False
    insert_content(cur, bill_id, content["lines"], content["charges"])
    return True


def save_bill(cur, user_id: str, bill_id: str, values: dict[str, Any]) -> None:
    """Save the whole bill as the owner sees it, if nobody saved it since (split-bill D2)."""
    bill = lock_bill(cur, user_id, bill_id)
    if bill["version"] != values["version"]:
        raise api_error(409, ErrorCode.SPLIT_BILL_CHANGED)
    members = list(dict.fromkeys(values["member_ids"]))
    payer = values["payer_person_id"]
    known = _known_people(cur, user_id, bill, [*members, payer] if payer else members)
    lines = []
    for line in values["lines"]:
        name = clean_text(line["name"])
        weights = {share["person_id"]: share["weight"] for share in line["shares"]}
        if not name or not set(weights) <= set(members) or len(weights) != len(line["shares"]):
            raise api_error(422, ErrorCode.SPLIT_BILL_INVALID)
        lines.append({**line, "name": name, "weights": weights})
    charges = [{**charge, "label": clean_text(charge["label"])} for charge in values["charges"]]
    if any(charge["amount"] > 0 if charge["kind"] == "discount" else charge["amount"] < 0 and charge["kind"] != "other"
           for charge in charges):
        raise api_error(422, ErrorCode.SPLIT_BILL_INVALID)
    _keep_paid_members(cur, bill, members, payer)
    self_pays = payer is not None and known[payer]["is_self"]
    expense_id = values["expense_id"] if self_pays else None
    if expense_id and expense_id != str(bill["expense_id"]):
        _check_expense(cur, user_id, expense_id)
    cur.execute(
        """UPDATE split_bills SET title = %s, bill_date = %s, total = %s, payer_person_id = %s, payer_name = %s,
               payer_opened_at = CASE WHEN payer_person_id = %s THEN payer_opened_at END, payments = %s, expense_id = %s, message_language = %s, version = version + 1, updated_at = NOW()
           WHERE id = %s""",
        (clean_text(values["title"]), values["bill_date"], values["total"], payer,
         known[payer]["name"] if payer else None, payer,
         Jsonb(clean_payments(values["payments"])), expense_id, values["message_language"], bill_id),
    )
    cur.execute("DELETE FROM split_bill_lines WHERE bill_id = %s", (bill_id,))
    cur.execute("DELETE FROM split_bill_members WHERE bill_id = %s AND NOT person_id = ANY(%s::uuid[])", (bill_id, members))
    cur.executemany(
        """INSERT INTO split_bill_members (user_id, bill_id, person_id, position, name) VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (bill_id, person_id) DO UPDATE SET position = EXCLUDED.position, name = EXCLUDED.name""",
        [(user_id, bill_id, person, index, known[person]["name"]) for index, person in enumerate(members)],
    )
    insert_content(cur, bill_id, lines, charges)


def _known_people(cur, user_id: str, bill: dict, people: list[str]) -> dict[str, dict]:
    """The named people; one removed from the list since may stay in a bill that already had them."""
    cur.execute(
        """SELECT p.id, p.name, p.is_self FROM split_people p
           WHERE p.user_id = %s AND p.id = ANY(%s::uuid[])
             AND (p.archived_at IS NULL OR p.id = %s
                  OR EXISTS (SELECT 1 FROM split_bill_members m WHERE m.bill_id = %s AND m.person_id = p.id))""",
        (user_id, people, bill["payer_person_id"], bill["id"]),
    )
    known = {str(row["id"]): row for row in cur.fetchall()}
    if set(known) != set(people):
        raise api_error(422, ErrorCode.SPLIT_BILL_INVALID)
    return known


def _keep_paid_members(cur, bill: dict, members: list[str], payer: str | None) -> None:
    """A recorded repayment belongs to this payer and person, so neither can go while it stands."""
    cur.execute(
        """SELECT person_id FROM split_bill_members
           WHERE bill_id = %s AND (paid_by_hand_at IS NOT NULL OR repayment_id IS NOT NULL)""", (bill["id"],))
    paid = {str(row["person_id"]) for row in cur.fetchall()}
    if paid and (not paid <= set(members) or payer in paid or payer != str(bill["payer_person_id"])):
        raise api_error(409, ErrorCode.SPLIT_BILL_MEMBER_PAID)


def _check_expense(cur, user_id: str, expense_id: str) -> None:
    cur.execute(
        f"""SELECT 1 FROM transactions t JOIN categories c ON c.id = t.category_id
            WHERE t.user_id = %s AND t.id = %s AND t.type = 'expense' AND t.movement_id IS NULL
              AND COALESCE(c.is_excluded_from_budget, FALSE) = FALSE AND {reportable_key_sql("c")}""",
        (user_id, expense_id),
    )
    if not cur.fetchone():
        raise api_error(422, ErrorCode.SPLIT_BILL_INVALID)


def delete_bill(cur, user_id: str, bill_id: str) -> list[str]:
    """Delete a bill and return its photo paths; transactions and links made from it stay."""
    lock_bill(cur, user_id, bill_id)
    paths = [row["path"] for row in photo_rows(cur, user_id, bill_id)]
    cur.execute("DELETE FROM split_bills WHERE user_id = %s AND id = %s", (user_id, bill_id))
    return paths


def mark_opened(cur, user_id: str, bill_id: str, person_id: str) -> None:
    cur.execute(
        """UPDATE split_bill_members SET message_opened_at = NOW()
           WHERE user_id = %s AND bill_id = %s AND person_id = %s RETURNING person_id""",
        (user_id, bill_id, person_id),
    )
    member = cur.fetchone()
    # A payer who did not order is no member, and still gets the summary.
    cur.execute(
        """UPDATE split_bills SET payer_opened_at = NOW()
           WHERE user_id = %s AND id = %s AND payer_person_id = %s RETURNING id""",
        (user_id, bill_id, person_id),
    )
    if not cur.fetchone() and not member:
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
