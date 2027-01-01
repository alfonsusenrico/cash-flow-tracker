"""Searching the ledger (find-transactions): an account's name finds its rows, and a move is one row.

All names, texts and amounts are synthetic.
"""
from datetime import datetime
from uuid import uuid4

import pytest

from test_ingestion_memory_and_purpose import owner  # noqa: F401 - fixture
from test_ledger_day_totals import JAKARTA, db, insert, listing
from test_notification_processing_database import notification_owner  # noqa: F401
from test_review_queue import manual_movement


def search(client, text, extra="logical_movements=true"):
    return listing(client, f"q={text}&limit=100&include=type_counts,daily_totals&{extra}")


def ids(page):
    return {row["id"] for row in page["transactions"]}


def named_movement(client, owner, name):
    """A movement whose legs carry this name instead of the generated one, which mentions the destination."""
    legs = manual_movement(client, owner)
    with db() as conn:
        conn.execute("UPDATE transactions SET name = %s WHERE id = ANY(%s)", (name, legs))
        conn.commit()


def test_an_account_name_finds_its_rows_and_a_parents_name_its_pockets(client, owner):
    now = datetime.now(JAKARTA)
    on_gopay = insert(owner, 12_000, now, account=owner["gopay"])
    in_pocket = insert(owner, 9_000, now, account=owner["main"])
    on_bca = insert(owner, 7_000, now)
    assert ids(search(client, "gopay")) == {on_gopay}
    assert ids(search(client, "bank%20jago")) == {in_pocket}
    assert ids(search(client, "kantong%20utama")) == {in_pocket}
    assert ids(search(client, "bca%20harian")) == {on_bca}
    assert search(client, "gopay")["summary"]["cumulative"]["spending"] == 12_000


@pytest.mark.parametrize("text, side", [("bca%20harian", "outbound"), ("gopay", "inbound")])
def test_a_move_is_one_row_from_the_side_that_matches(client, owner, text, side):
    named_movement(client, owner, "Geser contoh")
    page = search(client, text)
    assert [row["movement_role"] for row in page["transactions"]] == [side]
    assert page["total"] == page["type_counts"]["all"] == 1
    assert sum(day["count"] for day in page["daily_totals"]) == 1


def test_a_move_named_after_the_searched_destination_is_one_row(client, owner):
    manual_movement(client, owner)
    page = search(client, "gopay")
    assert [row["movement_role"] for row in page["transactions"]] == ["outbound"]
    assert page["total"] == page["type_counts"]["all"] == 1


def test_a_move_whose_sides_both_match_is_one_row_only_with_logical_movements(client, owner):
    named_movement(client, owner, "Geser contoh")
    page = search(client, "geser")
    assert [row["movement_role"] for row in page["transactions"]] == ["outbound"]
    assert search(client, "geser", "logical_movements=false")["total"] == 2
    # Another filter still lists the side it matches.
    assert search(client, "geser", f"logical_movements=true&account_id={owner['gopay']}")["total"] == 1


def test_the_search_still_reads_texts_and_links(client, owner):
    now = datetime.now(JAKARTA)
    named = insert(owner, 5_000, now, category=owner["makan"])
    assert ids(search(client, "minuman")) == {named}
    assert named in ids(search(client, "contoh"))
    assert search(client, "tidak-ada")["total"] == 0


def test_another_owner_with_the_same_account_name_is_never_listed(client, owner):
    mine = insert(owner, 5_000, datetime.now(JAKARTA), account=owner["gopay"])
    other, account = str(uuid4()), str(uuid4())
    with db() as conn:
        conn.execute("INSERT INTO users (id, username, name, password_hash, invite_code) VALUES (%s, %s, 'Lain', 'x', 'TEST')", (other, f"other_{uuid4().hex}"))
        conn.execute("INSERT INTO accounts (id, user_id, name, type, initial_balance) VALUES (%s, %s, 'GoPay', 'ewallet', 0)", (account, other))
        conn.execute("INSERT INTO transactions (user_id, account_id, type, amount, name, date) VALUES (%s, %s, 'expense', 1, 'Lain', now())", (other, account))
        conn.commit()
    try:
        assert ids(search(client, "gopay")) == {mine}
    finally:
        with db() as conn:
            conn.execute("DELETE FROM users WHERE id = %s", (other,))
            conn.commit()
