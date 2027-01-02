"""The purchase behind money set aside for a credit bill (ask-purchase-behind-set-aside).

Right after buying on a paylater account the owner moves the same amount into the pocket that will pay the
bill. That move is captured and the purchase is not, so the app asks for it unless typed purchases already
explain the amount. Nothing here records a purchase; `set_aside_answers` does, from the owner's answer.

Whether a question is open is never stored: it follows from the move, the setting and the linked purchases.
"""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime, timedelta
from typing import Any

from app.errors import ErrorCode, api_error
from app.i18n import account_language, t
from app.i18n.money import format_money
from app.services.credit_accounts import CREDIT_TYPE, refuse
from app.services.notification_mapping import version_tuple
from app.services.set_aside_matching import (
    DAYS_AFTER, DAYS_BEFORE, NEAR_AMOUNT, Purchase, explaining_purchases, near_purchases,
)

logger = logging.getLogger(__name__)

QUESTION_TYPE = "set_aside_purchase"
# Companions before this version refuse a question on a move, so only the web asks them.
MIN_COMPANION_VERSION = (2, 5, 0)
LIQUID_TYPES = frozenset({"cash", "bank", "wallet", "ewallet"})
SUGGESTION_LIMIT = 3
TEXT_MAX_LENGTH = 200
HISTORY_WINDOW = timedelta(days=365)
HISTORY_LIMIT = 400
NOT_PURCHASE = "not_purchase"

# A purchase typed or planned on the credit account; fees, balance corrections and linked moves are none.
PURCHASE_SQL = """({tx}.type = 'expense' AND {tx}.account_id = {account} AND {tx}.movement_id IS NULL
                   AND {tx}.fee_for_movement_id IS NULL AND {tx}.source <> 'reconcile')"""

MOVES_SQL = """
    set_aside_moves move
    JOIN transactions arrival ON arrival.id = move.transaction_id AND arrival.user_id = move.user_id
    JOIN accounts credit ON credit.id = move.credit_account_id AND credit.user_id = move.user_id
    JOIN accounts pocket ON pocket.id = arrival.account_id AND pocket.user_id = move.user_id
    CROSS JOIN LATERAL (
        SELECT COUNT(*) AS purchases, COALESCE(SUM(linked.amount), 0)::bigint AS amount
        FROM set_aside_purchases linked WHERE linked.move_id = move.transaction_id
    ) explained
"""
OPEN_SQL = f"""(move.dismissed_at IS NULL AND arrival.movement_id IS NOT NULL
    AND credit.set_aside_account_id = arrival.account_id AND NOT credit.is_archived AND NOT pocket.is_archived
    AND (explained.purchases = 0 OR arrival.amount - explained.amount > {NEAR_AMOUNT}))"""
MOVE_COLUMNS = """move.transaction_id, move.event_id, move.question_id, move.credit_account_id, move.replies,
    move.matches_automatically, move.dismissed_at, arrival.movement_id, arrival.amount AS moved_amount,
    arrival.date AS moved_at, credit.name AS credit_name, arrival.amount - explained.amount AS remaining,
    explained.purchases"""


def open_question_sql(tx: str) -> str:
    """The open question of a move's outgoing row, the one row the ledger lists for a move; yields `id`."""
    return f"""SELECT move.event_id AS id FROM {MOVES_SQL}
               WHERE {tx}.movement_role = 'outbound' AND move.user_id = {tx}.user_id
                 AND arrival.movement_id = {tx}.movement_id AND {OPEN_SQL}"""


def asks_companion(event: dict) -> bool:
    version = version_tuple(event.get("source_version"))
    return version is not None and version >= MIN_COMPANION_VERSION


# --- The setting ------------------------------------------------------------------------------------


def checked_pocket(cur, user_id: str, pocket_id: str | None, *, account_id: str | None, account_type: str) -> str | None:
    """The pocket a credit account's bill money is kept in, or the reason it cannot be that pocket."""
    if pocket_id is None:
        return None
    if account_type != CREDIT_TYPE:
        raise refuse("set_aside_credit_only")
    cur.execute(
        """SELECT a.type, a.instrument_type, a.is_archived,
                  EXISTS (SELECT 1 FROM accounts child WHERE child.parent_id = a.id AND NOT child.is_archived) AS has_pockets,
                  EXISTS (SELECT 1 FROM accounts other WHERE other.set_aside_account_id = a.id
                            AND other.id IS DISTINCT FROM %s::uuid) AS is_used
           FROM accounts a WHERE a.user_id = %s AND a.id = %s FOR UPDATE OF a""",
        (account_id, user_id, pocket_id),
    )
    pocket = cur.fetchone()
    if not pocket:
        raise api_error(404, ErrorCode.ACCOUNT_NOT_FOUND)
    if pocket["type"] not in LIQUID_TYPES or pocket["instrument_type"] or pocket["is_archived"] or pocket["has_pockets"]:
        raise refuse("set_aside_pocket_invalid")
    if pocket["is_used"]:
        raise refuse("set_aside_pocket_used")
    return pocket_id


def forget_archived(cur, user_id: str, account_id: str) -> None:
    """An archived credit account or pocket (or a pocket archived with its parent) no longer sets money aside."""
    cur.execute(
        """UPDATE accounts SET set_aside_account_id = NULL, updated_at = NOW()
           WHERE user_id = %s AND set_aside_account_id IS NOT NULL
             AND (id = %s OR set_aside_account_id = %s
                  OR set_aside_account_id IN (SELECT id FROM accounts WHERE user_id = %s AND parent_id = %s))""",
        (user_id, account_id, account_id, user_id, account_id),
    )


# --- Watching captured moves ------------------------------------------------------------------------


def watch_move(cur, user_id: str, event_id: str, movement_id: str) -> None:
    """Start asking about a captured move into a set-aside pocket, unless typed purchases explain it.

    A failure here never undoes the recorded move: the owner can still type the purchase.
    """
    from app.core.config import settings

    if not settings.set_aside_questions_enabled:
        return
    try:
        with cur.connection.transaction():
            cur.execute(
                """INSERT INTO set_aside_moves (transaction_id, user_id, event_id, credit_account_id)
                   SELECT arrival.id, arrival.user_id, %s, credit.id
                   FROM transactions arrival
                   JOIN accounts credit ON credit.user_id = arrival.user_id AND NOT credit.is_archived
                        AND credit.set_aside_account_id = arrival.account_id
                   JOIN transactions departure ON departure.user_id = arrival.user_id
                        AND departure.movement_id = arrival.movement_id AND departure.movement_role = 'outbound'
                   WHERE arrival.user_id = %s AND arrival.movement_id = %s AND arrival.movement_role = 'inbound'
                     -- A move the owner typed is not asked about, and neither is money drawn from the credit itself.
                     AND 'notification' IN (arrival.source, departure.source)
                     AND departure.account_id <> credit.id
                   ON CONFLICT (transaction_id) DO NOTHING
                   RETURNING credit_account_id""",
                (event_id, user_id, movement_id),
            )
            if row := cur.fetchone():
                match_purchases(cur, user_id, [str(row["credit_account_id"])])
                logger.info("Set-aside move watched")
    except Exception as error:
        logger.warning("Set-aside question failed error=%s", type(error).__name__)


def lock_account(cur, user_id: str, credit_account_id: str) -> None:
    """One writer of a credit account's links at a time; taken after any account or transaction row lock."""
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (f"set-aside:{user_id}:{credit_account_id}",))


def match_purchases(cur, user_id: str, account_ids: list[str | None]) -> None:
    """Link typed purchases again after one was saved, edited or deleted, or a move changed.

    `account_ids` are the accounts the change touched; anything but a credit account with a set-aside pocket,
    or such a pocket, costs one lookup.
    """
    touched = sorted({str(value) for value in account_ids if value})
    if not touched:
        return
    cur.execute(
        """SELECT id FROM accounts WHERE user_id = %s AND set_aside_account_id IS NOT NULL
             AND (id = ANY(%s::uuid[]) OR set_aside_account_id = ANY(%s::uuid[])) ORDER BY id""",
        (user_id, touched, touched),
    )
    for row in cur.fetchall():
        credit_id = str(row["id"])
        lock_account(cur, user_id, credit_id)
        _drop_broken_matches(cur, user_id, credit_id)
        _refresh_answered_amounts(cur, user_id, credit_id)
        _link_explained_moves(cur, user_id, credit_id)


def _drop_broken_matches(cur, user_id: str, credit_id: str) -> None:
    """An automatic match holds only while its purchases still equal the move; the owner's own links stay."""
    cur.execute(
        f"""DELETE FROM set_aside_purchases linked USING set_aside_moves move, transactions arrival
            WHERE linked.linked_by = 'match' AND linked.move_id = move.transaction_id
              AND move.user_id = %s AND move.credit_account_id = %s AND arrival.id = move.transaction_id
              AND (arrival.amount <> (SELECT SUM(every.amount) FROM set_aside_purchases every
                                      WHERE every.move_id = move.transaction_id)
                   OR EXISTS (
                       SELECT 1 FROM set_aside_purchases matched
                       JOIN transactions bought ON bought.id = matched.purchase_id
                       WHERE matched.move_id = move.transaction_id AND matched.linked_by = 'match'
                         AND NOT ({PURCHASE_SQL.format(tx="bought", account="move.credit_account_id")}
                                  AND bought.amount = matched.amount
                                  AND bought.date BETWEEN arrival.date - %s AND arrival.date + %s)))""",
        (user_id, credit_id, DAYS_BEFORE, DAYS_AFTER),
    )


def _refresh_answered_amounts(cur, user_id: str, credit_id: str) -> None:
    """While part of a move is unexplained, a corrected purchase changes how much is left."""
    cur.execute(
        f"""UPDATE set_aside_purchases linked SET amount = bought.amount
            FROM transactions bought
            WHERE linked.linked_by = 'answer' AND bought.id = linked.purchase_id AND bought.amount <> linked.amount
              AND linked.move_id IN (SELECT move.transaction_id FROM {MOVES_SQL}
                                     WHERE move.user_id = %s AND move.credit_account_id = %s AND {OPEN_SQL})""",
        (user_id, credit_id),
    )


def _link_explained_moves(cur, user_id: str, credit_id: str) -> None:
    moves = [move for move in open_moves(cur, user_id, credit_id=credit_id) if move["matches_automatically"]]
    if not moves:
        return
    unlinked = unlinked_purchases(cur, user_id, credit_id, [move["moved_at"] for move in moves])
    for move in sorted(moves, key=lambda item: item["moved_at"]):
        found = explaining_purchases(int(move["remaining"]), move["moved_at"], unlinked)
        for purchase in found:
            link_purchase(cur, user_id, move, purchase.id, purchase.amount, linked_by="match")
        taken = {purchase.id for purchase in found}
        unlinked = [purchase for purchase in unlinked if purchase.id not in taken]


def link_purchase(cur, user_id: str, move: dict, purchase_id: str, amount: int, *, linked_by: str) -> None:
    cur.execute(
        """INSERT INTO set_aside_purchases (purchase_id, user_id, move_id, amount, linked_by)
           VALUES (%s, %s, %s, %s, %s)""",
        (purchase_id, user_id, move["transaction_id"], amount, linked_by),
    )


def open_moves(cur, user_id: str, *, credit_id: str | None = None, movement_id: str | None = None,
               event_id: str | None = None, limit: int | None = None) -> list[dict]:
    """Moves that still ask, newest first."""
    cur.execute(
        f"""SELECT {MOVE_COLUMNS} FROM {MOVES_SQL}
            WHERE move.user_id = %s AND {OPEN_SQL}
              AND (%s::uuid IS NULL OR move.credit_account_id = %s::uuid)
              AND (%s::uuid IS NULL OR arrival.movement_id = %s::uuid)
              AND (%s::uuid IS NULL OR move.event_id = %s::uuid)
            ORDER BY arrival.date DESC, move.transaction_id LIMIT %s""",
        (user_id, credit_id, credit_id, movement_id, movement_id, event_id, event_id, limit),
    )
    return cur.fetchall()


def unlinked_purchases(cur, user_id: str, credit_id: str, moments: list[datetime]) -> list[Purchase]:
    cur.execute(
        f"""SELECT bought.id, bought.amount, bought.date FROM transactions bought
            WHERE bought.user_id = %s AND {PURCHASE_SQL.format(tx="bought", account="%s")}
              AND bought.date BETWEEN %s AND %s
              AND NOT EXISTS (SELECT 1 FROM set_aside_purchases linked WHERE linked.purchase_id = bought.id)""",
        (user_id, credit_id, min(moments) - DAYS_BEFORE, max(moments) + DAYS_AFTER),
    )
    return [Purchase(str(row["id"]), int(row["amount"]), row["date"]) for row in cur.fetchall()]


# --- The question -----------------------------------------------------------------------------------


def purchase_history(cur, user_id: str, credit_id: str, until: datetime) -> list[dict]:
    """Purchases on the credit account, newest first: what the owner may mean, and what is typed already."""
    cur.execute(
        f"""SELECT bought.id, bought.amount, bought.date, bought.name, bought.merchant, bought.review_status,
                   bought.category_id, c.name AS category_name, c.is_archived AS category_archived,
                   COALESCE(bought.kakeibo_type, c.kakeibo_type) AS kakeibo,
                   EXISTS (SELECT 1 FROM set_aside_purchases linked WHERE linked.purchase_id = bought.id) AS is_linked
            FROM transactions bought
            LEFT JOIN categories c ON c.id = bought.category_id AND c.user_id = bought.user_id
            WHERE bought.user_id = %s AND {PURCHASE_SQL.format(tx="bought", account="%s")} AND bought.date >= %s
            ORDER BY bought.date DESC, bought.id LIMIT %s""",
        (user_id, credit_id, until - HISTORY_WINDOW, HISTORY_LIMIT),
    )
    return cur.fetchall()


def suggestion_id(kind: str, *parts: Any) -> str:
    """Named after what it offers, so a list that changed since it was shown can never pick something else."""
    return kind[0] + hashlib.sha256("\x1f".join(str(part) for part in parts).encode()).hexdigest()[:15]


def _offered(kind: str, row: dict, *parts: Any) -> dict:
    return {
        "id": suggestion_id(kind, *parts), "kind": kind, "label": (row["name"] or row["merchant"])[:160],
        "merchant": row["merchant"], "notes": row["name"],
        "category_id": str(row["category_id"]) if row["category_id"] else None,
        "category_name": row["category_name"], "kakeibo": row["kakeibo"],
        "offset_category_id": None, "offset_category_name": None,
        "amount": int(row["amount"]), "date": row["date"].isoformat(),
    }


def typed_suggestions(move: dict, history: list[dict]) -> list[dict]:
    """Purchases typed already that may be this one: nearly the same amount, or the same amount twice."""
    rows = {str(row["id"]): row for row in history if not row["is_linked"] and (row["name"] or row["merchant"])}
    near = near_purchases(int(move["remaining"]), move["moved_at"],
                          [Purchase(key, int(row["amount"]), row["date"]) for key, row in rows.items()])
    return [{**_offered("typed", rows[item.id], item.id), "purchase_id": item.id} for item in near]


def earlier_suggestions(move: dict, history: list[dict]) -> list[dict]:
    """What the owner bought on this account before: the nearest amount first, then recency, then how often."""
    groups: dict[tuple, dict] = {}
    for row in history:
        if (not row["category_id"] or row["category_archived"] or row["review_status"] != "reviewed"
                or not (row["name"] or row["merchant"])):
            continue
        key = ((row["name"] or "").casefold(), (row["merchant"] or "").casefold(), str(row["category_id"]), row["kakeibo"])
        distance = abs(int(row["amount"]) - int(move["remaining"]))
        group = groups.setdefault(key, {"row": row, "distance": distance, "last": row["date"], "count": 0})
        group["count"] += 1
        group["distance"] = min(group["distance"], distance)
    ranked = sorted(groups.items(), key=lambda item: (item[1]["distance"], -item[1]["last"].timestamp(), -item[1]["count"]))
    return [_offered("earlier", group["row"], *key) for key, group in ranked]


def all_suggestions(move: dict, history: list[dict], language: str) -> list[dict]:
    typed = typed_suggestions(move, history)
    # A purchase offered as itself is not offered again as an example of its own name.
    shown = {item["purchase_id"] for item in typed}
    earlier = earlier_suggestions(move, [row for row in history if str(row["id"]) not in shown])
    last = {"id": NOT_PURCHASE, "kind": NOT_PURCHASE, "label": t(language, "questions.set_aside.not_purchase"),
            "merchant": None, "notes": None, "category_id": None, "category_name": None, "kakeibo": None,
            "offset_category_id": None, "offset_category_name": None, "amount": None, "date": None}
    return [*typed, *earlier, last]


def question_view(cur, user_id: str, move: dict, language: str, region: str, *, departure_id: str) -> dict:
    remaining = int(move["remaining"])
    code = "questions.set_aside.rest" if move["purchases"] else "questions.set_aside.purchase"
    params = {"account": move["credit_name"]}
    history = purchase_history(cur, user_id, str(move["credit_account_id"]), move["moved_at"])
    *offered, last = all_suggestions(move, history, language)
    return {
        "type": QUESTION_TYPE, "question_id": str(move["question_id"]), "transaction_id": departure_id,
        "direction": "expense", "amount": remaining, "moved_amount": int(move["moved_amount"]), "currency": "IDR",
        "language": language, "merchant": None, "account_name": move["credit_name"],
        "prompt": t(language, code, **params, amount=format_money(remaining, region, "inline")),
        "prompt_code": code, "prompt_params": params, "allows_text": True, "text_max_length": TEXT_MAX_LENGTH,
        "suggestions": [*offered[:SUGGESTION_LIMIT], last],
    }


def _departures(cur, user_id: str, movement_ids: list[str]) -> dict[str, dict]:
    cur.execute(
        """SELECT d.id, d.movement_id, d.type, d.amount, d.date, d.account_id, a.name AS account_name, d.name, d.note,
                  d.merchant, d.category_id, c.name AS category_name, d.kakeibo_type, d.review_status
           FROM transactions d JOIN accounts a ON a.id = d.account_id AND a.user_id = d.user_id
           LEFT JOIN categories c ON c.id = d.category_id AND c.user_id = d.user_id
           WHERE d.user_id = %s AND d.movement_id = ANY(%s::uuid[]) AND d.movement_role = 'outbound'""",
        (user_id, movement_ids),
    )
    return {str(row["movement_id"]): row for row in cur.fetchall()}


def companion_question(cur, event: dict) -> dict | None:
    """The open question of a recorded move, for a companion that can show one."""
    if not event.get("movement_id") or not asks_companion(event):
        return None
    user_id = str(event["user_id"])
    moves = open_moves(cur, user_id, event_id=str(event["id"]), limit=1)
    if not moves:
        return None
    departure = _departures(cur, user_id, [str(moves[0]["movement_id"])])[str(moves[0]["movement_id"])]
    return question_view(cur, user_id, moves[0], *account_language(cur, user_id), departure_id=str(departure["id"]))


def open_question_rows(cur, user_id: str, limit: int) -> list[dict]:
    """Open questions in the shape of `list_open_questions`: the event, the question and the move's row."""
    moves = open_moves(cur, user_id, limit=limit)
    if not moves:
        return []
    language, region = account_language(cur, user_id)
    departures = _departures(cur, user_id, [str(move["movement_id"]) for move in moves])
    rows = []
    for move in moves:
        departure = departures.get(str(move["movement_id"]))
        if departure is None:
            continue
        rows.append({
            **departure, "event_id": move["event_id"], "post_time": move["moved_at"],
            "active_question": question_view(cur, user_id, move, language, region, departure_id=str(departure["id"])),
        })
    return rows


# --- What the windows show --------------------------------------------------------------------------


def transaction_links(cur, user_id: str, transaction: dict) -> dict | None:
    """The purchases behind a move, or the move a purchase explains; None when there is no such link."""
    if transaction.get("movement_id"):
        cur.execute(
            f"""SELECT {MOVE_COLUMNS}, {OPEN_SQL} AS is_open FROM {MOVES_SQL}
                WHERE move.user_id = %s AND arrival.movement_id = %s""",
            (user_id, transaction["movement_id"]),
        )
        move = cur.fetchone()
        if not move:
            return None
        cur.execute(
            """SELECT bought.id, bought.name, bought.merchant, bought.amount, bought.date
               FROM set_aside_purchases linked JOIN transactions bought ON bought.id = linked.purchase_id
               WHERE linked.user_id = %s AND linked.move_id = %s ORDER BY bought.date, bought.id""",
            (user_id, move["transaction_id"]),
        )
        purchases = [{"id": str(row["id"]), "name": row["name"] or row["merchant"], "amount": int(row["amount"]),
                      "date": row["date"].isoformat()} for row in cur.fetchall()]
        return {
            "role": "move", "credit_account_name": move["credit_name"], "asks": bool(move["is_open"]),
            "not_purchase": move["dismissed_at"] is not None,
            "remaining": int(move["remaining"]) if move["is_open"] else 0, "purchases": purchases,
        }
    cur.execute(
        """SELECT departure.id, departure.amount, departure.date, source.name AS source_name, pocket.name AS pocket_name
           FROM set_aside_purchases linked
           JOIN transactions arrival ON arrival.id = linked.move_id
           JOIN transactions departure ON departure.movement_id = arrival.movement_id
                AND departure.user_id = arrival.user_id AND departure.movement_role = 'outbound'
           JOIN accounts source ON source.id = departure.account_id
           JOIN accounts pocket ON pocket.id = arrival.account_id
           WHERE linked.user_id = %s AND linked.purchase_id = %s""",
        (user_id, transaction["id"]),
    )
    move = cur.fetchone()
    if not move:
        return None
    return {"role": "purchase", "move": {
        "id": str(move["id"]), "amount": int(move["amount"]), "date": move["date"].isoformat(),
        "source_name": move["source_name"], "pocket_name": move["pocket_name"],
    }}


def separate_purchase(cur, user_id: str, purchase_id: str) -> None:
    """ "Bukan untuk belanja ini": the move asks again, and from now on only the owner links it."""
    cur.execute(
        """SELECT move.credit_account_id FROM set_aside_purchases linked
           JOIN set_aside_moves move ON move.transaction_id = linked.move_id
           WHERE linked.user_id = %s AND linked.purchase_id = %s""",
        (user_id, purchase_id),
    )
    found = cur.fetchone()
    if not found:
        raise api_error(404, ErrorCode.SET_ASIDE_LINK_NOT_FOUND)
    lock_account(cur, user_id, str(found["credit_account_id"]))
    cur.execute("DELETE FROM set_aside_purchases WHERE user_id = %s AND purchase_id = %s RETURNING move_id",
                (user_id, purchase_id))
    removed = cur.fetchone()
    if not removed:
        raise api_error(404, ErrorCode.SET_ASIDE_LINK_NOT_FOUND)
    cur.execute(
        """UPDATE set_aside_moves SET matches_automatically = FALSE, question_id = gen_random_uuid()
           WHERE user_id = %s AND transaction_id = %s""",
        (user_id, removed["move_id"]),
    )
    match_purchases(cur, user_id, [str(found["credit_account_id"])])


