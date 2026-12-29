"""V61 removes stored invalid links and allocates the rest as the service does. Synthetic data only."""
from pathlib import Path
from uuid import uuid4

import pytest

from test_reimbursement_links import LAST_CYCLE, THIS_CYCLE, held, link, owner, reimbursement, row  # noqa: F401 - fixture

MIGRATION = next((Path(__file__).resolve().parents[2] / "db/migrations").glob("V61__*.sql"))


def execute(query, *params):
    from app.db.pool import db_conn

    with db_conn() as conn:
        conn.execute(query, params or None)
        conn.commit()


def run_migration():
    execute(MIGRATION.read_text())


def move_silently(transaction_id, category_id):
    """The state an earlier release left: the category moved and the links stayed."""
    execute("UPDATE transactions SET category_id = %s WHERE id = %s", category_id, transaction_id)


def links_of(owner):
    from app.db.pool import db_conn

    with db_conn() as conn:
        rows = conn.execute(
            "SELECT reimbursement_id, expense_id, amount FROM reimbursement_links WHERE user_id = %s", (owner["user_id"],),
        ).fetchall()
    return {(str(item["reimbursement_id"]), str(item["expense_id"])): int(item["amount"]) for item in rows}


def test_invalid_links_go_and_the_rest_match_the_service(client, owner):
    from app.db.pool import db_conn
    from app.services.reimbursement_links import reallocate

    expenses = [row(owner, "food", amount, LAST_CYCLE.replace(minute=minute)) for minute, amount in enumerate((60_000, 45_000, 90_000))]
    incomes = [reimbursement(owner, amount, THIS_CYCLE.replace(minute=minute)) for minute, amount in enumerate((80_000, 70_000, 55_000))]
    link(client, incomes[0], expenses[:2])
    link(client, incomes[1], expenses)
    link(client, incomes[2], expenses[1:])
    move_silently(incomes[0], owner["other_income"])

    run_migration()

    migrated = links_of(owner)
    assert {pair[0] for pair in migrated} == set(incomes[1:])
    with db_conn() as conn:
        with conn.cursor() as cur:
            reallocate(cur, owner["user_id"], reimbursement_ids=set(incomes[1:]))
        conn.commit()
    assert links_of(owner) == migrated
    assert migrated == {
        (incomes[1], expenses[0]): 60_000, (incomes[1], expenses[1]): 10_000, (incomes[1], expenses[2]): 0,
        (incomes[2], expenses[1]): 35_000, (incomes[2], expenses[2]): 20_000,
    }


@pytest.mark.parametrize("change", [
    "UPDATE transactions SET movement_id = gen_random_uuid(), movement_role = 'outbound' WHERE id = %s",
    "UPDATE transactions SET type = 'income' WHERE id = %s",
])
def test_links_to_rows_that_are_not_plain_expenses_go(client, owner, change):
    expense = row(owner, "food", 60_000, THIS_CYCLE)
    link(client, reimbursement(owner, 40_000, THIS_CYCLE), [expense])
    execute(change, expense)
    run_migration()
    assert held(expense) == {}


def test_valid_links_and_a_second_run_change_nothing(client, owner):
    expense = row(owner, "food", 60_000, THIS_CYCLE)
    link(client, reimbursement(owner, 40_000, THIS_CYCLE), [expense])
    before = links_of(owner)
    run_migration()
    run_migration()
    assert links_of(owner) == before


def test_facts_are_scoped_to_their_owner_and_checked(client, owner):
    import psycopg

    insert = """INSERT INTO investment_trades (movement_id, user_id, account_id, action, units, price)
                VALUES (%s, %s, %s, %s, %s, 1000)"""
    movement = str(uuid4())
    execute(insert, movement, owner["stranger_id"], owner["stranger_cash"], "buy", 1)
    for action, units in (("hold", 1), ("buy", 0)):
        with pytest.raises(psycopg.errors.CheckViolation):
            execute(insert, str(uuid4()), owner["user_id"], owner["cash"], action, units)
    execute("DELETE FROM users WHERE id = %s", owner["stranger_id"])
    from app.db.pool import db_conn

    with db_conn() as conn:
        assert conn.execute("SELECT 1 FROM investment_trades WHERE movement_id = %s", (movement,)).fetchone() is None
