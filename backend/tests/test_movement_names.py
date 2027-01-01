"""A move recorded in the form without a name is named by its destination (name-hand-made-moves).

All names and amounts are synthetic. `notification_owner` has the pockets "Kantong Utama" and "Dana Darurat" under
"Bank Jago", and "BCA Harian" and "GoPay" without a parent.
"""
from pathlib import Path

import pytest

from app.db.pool import db_conn
from test_notification_processing_database import notification_owner  # noqa: F401 - fixture

V64 = Path(__file__).resolve().parents[2] / "db/migrations/V64__name_unnamed_movements.sql"


def legs(movement_id):
    with db_conn() as conn:
        rows = conn.execute(
            "SELECT movement_role, name, owner_edited_at FROM transactions WHERE movement_id = %s", (movement_id,),
        ).fetchall()
    assert {row["movement_role"] for row in rows} == {"outbound", "inbound"}
    return rows


def names(movement_id):
    return {row["name"] for row in legs(movement_id)}


def move(client, owner, source, target, **extra):
    response = client.post("/api/movements", json={
        "source_account_id": owner[source], "target_account_id": owner[target], "amount": 50_000, **extra,
    })
    assert response.status_code == 200, response.text
    return response.json()["movement_id"]


def edit(client, owner, movement_id, source, target, **extra):
    response = client.patch(f"/api/movements/{movement_id}", json={
        "source_account_id": owner[source], "target_account_id": owner[target], "amount": 50_000, **extra,
    })
    assert response.status_code == 200, response.text


@pytest.mark.parametrize("extra", [{}, {"notes": None}, {"notes": "   "}])
def test_an_unnamed_move_is_named_by_its_destination(client, notification_owner, extra):  # noqa: F811
    assert names(move(client, notification_owner, "gopay", "emergency", **extra)) == {"Pindah saldo ke Bank Jago · Dana Darurat"}
    assert names(move(client, notification_owner, "emergency", "bca", **extra)) == {"Pindah saldo ke BCA Harian"}


def test_a_move_into_a_bank_is_named_by_the_pocket_that_received_it(client, notification_owner):  # noqa: F811
    assert names(move(client, notification_owner, "gopay", "jago")) == {"Pindah saldo ke Bank Jago · Kantong Utama"}


def test_a_typed_name_is_kept_when_the_destination_changes(client, notification_owner):  # noqa: F811
    movement_id = move(client, notification_owner, "gopay", "emergency", notes=" Jatah bulanan ")
    assert names(movement_id) == {"Jatah bulanan"}
    edit(client, notification_owner, movement_id, "gopay", "bca", notes="Jatah bulanan")
    assert names(movement_id) == {"Jatah bulanan"}


@pytest.mark.parametrize("sent", ["Pindah saldo ke Bank Jago · Dana Darurat", None])
def test_a_generated_name_follows_a_new_destination_without_counting_as_a_rename(client, notification_owner, sent):  # noqa: F811
    movement_id = move(client, notification_owner, "gopay", "emergency")
    edit(client, notification_owner, movement_id, "gopay", "bca", notes=sent)
    assert names(movement_id) == {"Pindah saldo ke BCA Harian"}
    assert all(row["owner_edited_at"] is None for row in legs(movement_id))


def test_clearing_the_name_returns_the_generated_one(client, notification_owner):  # noqa: F811
    movement_id = move(client, notification_owner, "gopay", "emergency", notes="Jatah bulanan")
    edit(client, notification_owner, movement_id, "gopay", "emergency", notes=None)
    assert names(movement_id) == {"Pindah saldo ke Bank Jago · Dana Darurat"}
    assert all(row["owner_edited_at"] is not None for row in legs(movement_id))


def test_the_migration_names_only_old_unnamed_moves_once(client, notification_owner):  # noqa: F811
    unnamed = move(client, notification_owner, "gopay", "emergency")
    plain = move(client, notification_owner, "emergency", "bca")
    named = move(client, notification_owner, "gopay", "bca", notes="Jatah bulanan")
    with db_conn() as conn:
        conn.execute("UPDATE transactions SET name = 'Internal Movement' WHERE movement_id = ANY(%s::uuid[])", ([unnamed, plain],))
        assert conn.execute(V64.read_text()).rowcount == 4
        assert conn.execute(V64.read_text()).rowcount == 0
        conn.commit()
    assert names(unnamed) == {"Pindah saldo ke Bank Jago · Dana Darurat"}
    assert names(plain) == {"Pindah saldo ke BCA Harian"}
    assert names(named) == {"Jatah bulanan"}
