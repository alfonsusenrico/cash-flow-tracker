"""The people the owner splits bills with, their WhatsApp numbers and where they receive money (split-bill D2).

Numbers and payment details never reach the model or a log.
"""

from __future__ import annotations

import re

from psycopg.types.json import Jsonb

from app.errors import ErrorCode, api_error

_PHONE_PUNCTUATION = re.compile(r"[\s().\-]+")
_PHONE = re.compile(r"[1-9][0-9]{7,14}")
_UNPRINTABLE = re.compile(r"[\x00-\x1f\x7f\u200b-\u200f\u2028-\u202e\u2066-\u2069]+")


def clean_text(value: str | None) -> str:
    """One printable line: names and items end up in a message, where a line break could fake another entry."""
    return " ".join(_UNPRINTABLE.sub(" ", value or "").split())


def normalize_phone(value: str | None) -> str | None:
    """International digits without "+": "0812-0000-0001" and "+62 812 0000 0001" are both "6281200000001"."""
    text = _PHONE_PUNCTUATION.sub("", value or "")
    if not text:
        return None
    international = text.startswith("+") or text.startswith("00")
    digits = text.removeprefix("+").removeprefix("00") if international else text
    if not international:
        if digits.startswith("0"):
            digits = "62" + digits[1:]
        elif digits.startswith("8"):
            digits = "62" + digits
    if not _PHONE.fullmatch(digits):
        raise api_error(422, ErrorCode.SPLIT_PERSON_PHONE_INVALID)
    return digits


def clean_payments(payments: list[dict]) -> list[dict]:
    return [{name: clean_text(item.get(name)) for name in ("provider", "number", "holder")} for item in payments]


def person_view(row: dict) -> dict:
    return {"id": str(row["id"]), "name": row["name"], "phone": row["phone"], "payments": row["payments"],
            "is_self": row["is_self"]}


def ensure_self(cur, user_id: str) -> None:
    """The owner is a person too, so they can be the payer or have a share; created once from the account's name."""
    cur.execute(
        """INSERT INTO split_people (user_id, name, is_self)
           SELECT id, LEFT(COALESCE(NULLIF(btrim(name), ''), username), 60), TRUE FROM users WHERE id = %s
           ON CONFLICT DO NOTHING""",
        (user_id,),
    )


def list_people(cur, user_id: str) -> list[dict]:
    ensure_self(cur, user_id)
    cur.execute(
        """SELECT * FROM split_people WHERE user_id = %s AND archived_at IS NULL
           ORDER BY is_self DESC, lower(name), id""",
        (user_id,),
    )
    return [person_view(row) for row in cur.fetchall()]


def save_person(cur, user_id: str, person_id: str | None, *, name: str, phone: str | None, payments: list[dict]) -> dict:
    values = (clean_text(name)[:60], normalize_phone(phone), Jsonb(clean_payments(payments)))
    if not values[0]:
        raise api_error(422, ErrorCode.SPLIT_BILL_INVALID)
    if person_id is None:
        cur.execute(
            "INSERT INTO split_people (name, phone, payments, user_id) VALUES (%s, %s, %s, %s) RETURNING *",
            (*values, user_id),
        )
    else:
        cur.execute(
            """UPDATE split_people SET name = %s, phone = %s, payments = %s, updated_at = NOW()
               WHERE user_id = %s AND id = %s AND archived_at IS NULL RETURNING *""",
            (*values, user_id, person_id),
        )
    row = cur.fetchone()
    if row is None:
        raise api_error(404, ErrorCode.SPLIT_PERSON_NOT_FOUND)
    return person_view(row)


def remove_person(cur, user_id: str, person_id: str) -> None:
    """Forget a person. One who appears in a bill keeps only their name there; number and accounts are erased."""
    cur.execute("SELECT is_self FROM split_people WHERE user_id = %s AND id = %s AND archived_at IS NULL FOR UPDATE",
                (user_id, person_id))
    row = cur.fetchone()
    if row is None:
        raise api_error(404, ErrorCode.SPLIT_PERSON_NOT_FOUND)
    if row["is_self"]:
        raise api_error(409, ErrorCode.SPLIT_PERSON_SELF)
    cur.execute(
        """SELECT EXISTS (SELECT 1 FROM split_bill_members WHERE user_id = %(user)s AND person_id = %(person)s)
               OR EXISTS (SELECT 1 FROM split_bills WHERE user_id = %(user)s AND payer_person_id = %(person)s) AS used""",
        {"user": user_id, "person": person_id},
    )
    if cur.fetchone()["used"]:
        cur.execute(
            """UPDATE split_people SET archived_at = NOW(), phone = NULL, payments = '[]'::jsonb, updated_at = NOW()
               WHERE user_id = %s AND id = %s""", (user_id, person_id))
    else:
        cur.execute("DELETE FROM split_people WHERE user_id = %s AND id = %s", (user_id, person_id))
