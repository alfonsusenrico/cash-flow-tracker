"""DB-backed tests for Batch 3: atomic batch reconciliation and bulk transaction actions."""

from __future__ import annotations

from uuid import uuid4

from fastapi.testclient import TestClient

from app.db.pool import db_conn
from signed_in import signed_in


def _create_user() -> str:
    user_id = str(uuid4())
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO users (id, username, name, password_hash, invite_code, language, region, currency)
                VALUES (%s, %s, %s, 'synthetic-hash', 'TESTCODE', 'id', 'ID', 'IDR')
                """,
                (user_id, f"batch3_{uuid4().hex[:12]}", "Batch Three Owner"),
            )
            conn.commit()
    return user_id


def _as_user(client: TestClient, user_id: str) -> TestClient:
    from app.main import app  # noqa: PLC0415
    from app.services.auth import get_current_user  # noqa: PLC0415

    client.headers.update({"Origin": "https://testserver"})
    app.dependency_overrides[get_current_user] = signed_in(
        {"id": user_id, "username": f"u_{user_id[:8]}", "currency": "IDR"},
        language="id",
        region="ID",
    )
    return client


def _create_account(session: TestClient, **payload) -> dict:
    res = session.post("/api/accounts", json=payload)
    assert res.status_code == 200, res.text
    return res.json()["account"]


def _create_category(session: TestClient, name: str, kind: str = "expense", kakeibo_type: str | None = "need") -> str:
    payload = {"name": name, "kind": kind}
    if kind == "expense" and kakeibo_type:
        payload["kakeibo_type"] = kakeibo_type
    res = session.post("/api/categories", json=payload)
    assert res.status_code == 200, res.text
    return str(res.json()["category"]["id"])


def _create_tx(session: TestClient, **payload) -> str:
    res = session.post("/api/transactions", json=payload)
    assert res.status_code == 200, res.text
    return str(res.json()["transaction_id"])


def _set_reconciliation_required(user_id: str, account_id: str) -> None:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE accounts
                SET reconciliation_required = TRUE,
                    reconciliation_reason = 'balance_mismatch'
                WHERE user_id = %s AND id = %s
                """,
                (user_id, account_id),
            )
            conn.commit()


def _account_row(user_id: str, account_id: str) -> dict:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, reconciliation_required, reconciliation_reason
                FROM accounts
                WHERE user_id = %s AND id = %s
                """,
                (user_id, account_id),
            )
            return dict(cur.fetchone())


def _balance_match_count(user_id: str, account_id: str) -> int:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) AS n FROM account_balance_matches WHERE user_id = %s AND account_id = %s",
                (user_id, account_id),
            )
            return int(cur.fetchone()["n"])


def _tx_row(user_id: str, tx_id: str) -> dict:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, category_id, kakeibo_type, review_status, source, name, amount, type
                FROM transactions
                WHERE user_id = %s AND id = %s
                """,
                (user_id, tx_id),
            )
            return dict(cur.fetchone())


def _tx_tag_names(user_id: str, tx_id: str) -> list[str]:
    with db_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT tg.name
                FROM transaction_tags link
                JOIN tags tg ON tg.id = link.tag_id
                WHERE link.user_id = %s AND link.transaction_id = %s
                ORDER BY lower(tg.name), tg.name
                """,
                (user_id, tx_id),
            )
            return [row["name"] for row in cur.fetchall()]


def test_batch_reconcile_updates_multiple_pockets_atomically(client: TestClient):
    user_id = _create_user()
    session = _as_user(client, user_id)
    if True:
        parent = _create_account(session, name="Bank Contoh", type="bank", initial_balance=0)
        pocket_up = _create_account(
            session, name="Kantong Utama", type="bank", parent_id=parent["id"], initial_balance=1_000_000,
        )
        pocket_same = _create_account(
            session, name="Kantong Cadangan", type="bank", parent_id=parent["id"], initial_balance=500_000,
        )
        pocket_down = _create_account(
            session, name="Dompet Tunai", type="cash", initial_balance=250_000,
        )
        _set_reconciliation_required(user_id, pocket_up["id"])
        _set_reconciliation_required(user_id, pocket_same["id"])

        res = session.post(
            "/api/accounts/batch-reconcile",
            json={
                "notes": "Bunga bulanan",
                "record_match": True,
                "items": [
                    {"account_id": pocket_up["id"], "actual_balance": 1_015_000},
                    {"account_id": pocket_same["id"], "actual_balance": 500_000},
                    {"account_id": pocket_down["id"], "actual_balance": 230_000, "notes": "Uang receh"},
                ],
            },
        )
        assert res.status_code == 200, res.text
        body = res.json()
        assert body["ok"] is True
        assert body["reconciled_count"] == 3
        assert body["adjusted_count"] == 2
        assert body["matched_count"] == 3

        by_id = {item["account_id"]: item for item in body["results"]}
        assert by_id[pocket_up["id"]]["diff"] == 15_000
        assert by_id[pocket_up["id"]]["transaction_id"] is not None
        assert by_id[pocket_same["id"]]["diff"] == 0
        assert by_id[pocket_same["id"]]["transaction_id"] is None
        assert by_id[pocket_down["id"]]["diff"] == -20_000
        assert by_id[pocket_down["id"]]["transaction_id"] is not None

        up_tx = _tx_row(user_id, by_id[pocket_up["id"]]["transaction_id"])
        down_tx = _tx_row(user_id, by_id[pocket_down["id"]]["transaction_id"])
        assert (up_tx["type"], up_tx["amount"], up_tx["name"], up_tx["source"]) == ("income", 15_000, "Bunga bulanan", "reconcile")
        assert (down_tx["type"], down_tx["amount"], down_tx["name"], down_tx["source"]) == ("expense", 20_000, "Uang receh", "reconcile")

        assert _account_row(user_id, pocket_up["id"])["reconciliation_required"] is False
        assert _account_row(user_id, pocket_same["id"])["reconciliation_required"] is False
        assert _balance_match_count(user_id, pocket_up["id"]) == 1
        assert _balance_match_count(user_id, pocket_same["id"]) == 1
        assert _balance_match_count(user_id, pocket_down["id"]) == 1

        # Verify balances reflected in GET /api/accounts
        accounts_list = session.get("/api/accounts").json()["accounts"]
        flat = [acc for acc in accounts_list] + [
            child for acc in accounts_list for child in (acc.get("children") or [])
        ]
        balances = {acc["id"]: acc["balance"] for acc in flat}
        assert balances[pocket_up["id"]] == 1_015_000
        assert balances[pocket_same["id"]] == 500_000
        assert balances[pocket_down["id"]] == 230_000


def test_batch_reconcile_rolls_back_on_credit_parent_amount_or_foreign_account(client: TestClient):
    user_a = _create_user()
    user_b = _create_user()
    owner_b = _as_user(client, user_b)
    foreign = _create_account(owner_b, name="Milik Lain", type="bank", initial_balance=100_000)
    owner_a = _as_user(client, user_a)
    if True:
        parent = _create_account(owner_a, name="Induk Bank", type="bank", initial_balance=0)
        pocket = _create_account(owner_a, name="Kantong A", type="bank", parent_id=parent["id"], initial_balance=400_000)
        credit = _create_account(owner_a, name="Kartu Kredit", type="credit", initial_balance=-200_000, credit_limit=2_000_000)
        _set_reconciliation_required(user_a, pocket["id"])

        # 1. Credit account in batch -> 422, pocket untouched
        r_credit = owner_a.post(
            "/api/accounts/batch-reconcile",
            json={
                "items": [
                    {"account_id": pocket["id"], "actual_balance": 450_000},
                    {"account_id": credit["id"], "actual_balance": 0},
                ],
            },
        )
        assert r_credit.status_code == 422
        assert r_credit.json()["detail"]["code"] == "credit_account_not_allowed"

        # 2. Parent with active pockets -> 409, pocket untouched
        r_parent = owner_a.post(
            "/api/accounts/batch-reconcile",
            json={
                "items": [
                    {"account_id": pocket["id"], "actual_balance": 450_000},
                    {"account_id": parent["id"], "actual_balance": 400_000},
                ],
            },
        )
        assert r_parent.status_code == 409
        assert r_parent.json()["detail"]["code"] == "account_has_pockets"

        # 3. Another owner's account -> 404, pocket untouched
        r_foreign = owner_a.post(
            "/api/accounts/batch-reconcile",
            json={
                "items": [
                    {"account_id": pocket["id"], "actual_balance": 450_000},
                    {"account_id": foreign["id"], "actual_balance": 100_000},
                ],
            },
        )
        assert r_foreign.status_code == 404
        assert r_foreign.json()["detail"]["code"] == "account_not_found"

        # 4. Duplicate account_id or empty items -> 422
        assert owner_a.post(
            "/api/accounts/batch-reconcile",
            json={"items": []},
        ).status_code == 422
        assert owner_a.post(
            "/api/accounts/batch-reconcile",
            json={
                "items": [
                    {"account_id": pocket["id"], "actual_balance": 400_000},
                    {"account_id": pocket["id"], "actual_balance": 410_000},
                ],
            },
        ).status_code == 422

        # Confirm zero side effects on pocket
        assert _account_row(user_a, pocket["id"])["reconciliation_required"] is True
        assert _balance_match_count(user_a, pocket["id"]) == 0
        accounts_list = owner_a.get("/api/accounts").json()["accounts"]
        flat = accounts_list + [child for acc in accounts_list for child in (acc.get("children") or [])]
        assert next(acc for acc in flat if acc["id"] == pocket["id"])["balance"] == 400_000


def test_bulk_transactions_set_category_and_mark_reviewed_with_undo(client: TestClient):
    user_id = _create_user()
    session = _as_user(client, user_id)
    if True:
        wallet = _create_account(session, name="Dompet Utama", type="wallet", initial_balance=1_000_000)
        cat_food = _create_category(session, "Makan Uji", kind="expense", kakeibo_type="need")
        cat_snack = _create_category(session, "Jajan Uji", kind="expense", kakeibo_type="want")
        cat_salary = _create_category(session, "Bonus Uji", kind="income", kakeibo_type=None)

        tx1 = _create_tx(
            session, account_id=wallet["id"], category_id=cat_food, type="expense",
            amount=25_000, name="Kopi pagi", review_status="needs_review",
        )
        tx2 = _create_tx(
            session, account_id=wallet["id"], category_id=cat_food, type="expense",
            amount=30_000, name="Roti sore", review_status="needs_review",
        )
        tx_inc = _create_tx(
            session, account_id=wallet["id"], category_id=cat_salary, type="income",
            amount=100_000, name="Bonus", review_status="needs_review",
        )

        # Mixed expense + income rejected atomically
        bad = session.post(
            "/api/transactions/bulk",
            json={
                "action": "set_category",
                "transaction_ids": [tx1, tx_inc],
                "category_id": cat_snack,
            },
        )
        assert bad.status_code == 422
        assert bad.json()["detail"]["code"] == "category_type_mismatch"
        assert str(_tx_row(user_id, tx1)["category_id"]) == cat_food

        # Set category on both expenses with undo
        ok = session.post(
            "/api/transactions/bulk",
            json={
                "action": "set_category",
                "transaction_ids": [tx1, tx2],
                "category_id": cat_snack,
                "kakeibo_type": "want",
            },
        )
        assert ok.status_code == 200, ok.text
        body = ok.json()
        assert body["updated_count"] == 2
        assert body["undo_token"]
        for tid in (tx1, tx2):
            row = _tx_row(user_id, tid)
            assert str(row["category_id"]) == cat_snack
            assert row["kakeibo_type"] == "want"
            assert row["review_status"] == "reviewed"

        # Undo restores prior categories
        undone = session.post("/api/review/undo", json={"undo_token": body["undo_token"]})
        assert undone.status_code == 200, undone.text
        for tid in (tx1, tx2):
            assert str(_tx_row(user_id, tid)["category_id"]) == cat_food

        # Mark reviewed on all three rows with undo
        marked = session.post(
            "/api/transactions/bulk",
            json={"action": "mark_reviewed", "transaction_ids": [tx1, tx2, tx_inc]},
        )
        assert marked.status_code == 200, marked.text
        assert marked.json()["updated_count"] == 3
        assert marked.json()["undo_token"]
        assert _tx_row(user_id, tx_inc)["review_status"] == "reviewed"

        undone_mark = session.post("/api/review/undo", json={"undo_token": marked.json()["undo_token"]})
        assert undone_mark.status_code == 200, undone_mark.text
        assert _tx_row(user_id, tx_inc)["review_status"] == "needs_review"


def test_bulk_transactions_tags_atomicity_movement_rejection_and_ownership(client: TestClient):
    user_a = _create_user()
    user_b = _create_user()
    owner_b = _as_user(client, user_b)
    wallet_b = _create_account(owner_b, name="Dompet B", type="wallet", initial_balance=500_000)
    cat_b = _create_category(owner_b, "Makan B", kind="expense", kakeibo_type="need")
    tx_foreign = _create_tx(owner_b, account_id=wallet_b["id"], category_id=cat_b, type="expense", amount=10_000, name="Luar")
    owner_a = _as_user(client, user_a)
    if True:
        wallet_a = _create_account(owner_a, name="Dompet A", type="wallet", initial_balance=1_000_000)
        bank_a = _create_account(owner_a, name="Bank A", type="bank", initial_balance=1_000_000)
        cat_a = _create_category(owner_a, "Belanja Rutin", kind="expense", kakeibo_type="need")

        tx1 = _create_tx(owner_a, account_id=wallet_a["id"], category_id=cat_a, type="expense", amount=15_000, name="Satu")
        tx2 = _create_tx(owner_a, account_id=wallet_a["id"], category_id=cat_a, type="expense", amount=20_000, name="Dua")

        mv = owner_a.post(
            "/api/movements",
            json={
                "source_account_id": bank_a["id"],
                "target_account_id": wallet_a["id"],
                "amount": 50_000,
                "name": "Pindah saldo uji",
            },
        )
        assert mv.status_code == 200, mv.text
        mv_tx_id = str(mv.json()["expense_transaction_id"])

        # Movement leg rejected for add_tags, remove_tags, set_category
        for payload in (
            {"action": "add_tags", "transaction_ids": [tx1, mv_tx_id], "new_tags": ["liburan"]},
            {"action": "set_category", "transaction_ids": [tx1, mv_tx_id], "category_id": cat_a},
        ):
            r = owner_a.post("/api/transactions/bulk", json=payload)
            assert r.status_code == 409, r.text
            assert r.json()["detail"]["code"] == "movement_leg_not_editable"
        assert _tx_tag_names(user_a, tx1) == []

        # Foreign transaction rejected with 404
        r_foreign = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "add_tags", "transaction_ids": [tx1, tx_foreign], "new_tags": ["proyek"]},
        )
        assert r_foreign.status_code == 404
        assert r_foreign.json()["detail"]["code"] == "transactions_not_found"
        assert _tx_tag_names(user_a, tx1) == []

        # Attach 9 tags to tx2 first
        nine_tags = [f"tag-{i}" for i in range(9)]
        r_nine = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "add_tags", "transaction_ids": [tx2], "new_tags": nine_tags},
        )
        assert r_nine.status_code == 200, r_nine.text
        assert len(_tx_tag_names(user_a, tx2)) == 9

        # Adding 2 more tags to [tx1, tx2] hits 10-tag limit on tx2 and rolls back tx1 too!
        r_limit = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "add_tags", "transaction_ids": [tx1, tx2], "new_tags": ["kelebihan-1", "kelebihan-2"]},
        )
        assert r_limit.status_code == 422, r_limit.text
        assert r_limit.json()["detail"]["code"] == "tag_limit"
        assert _tx_tag_names(user_a, tx1) == []
        assert len(_tx_tag_names(user_a, tx2)) == 9

        # Adding 1 tag succeeds for both tx1 (1 tag) and tx2 (10 tags)
        r_add = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "add_tags", "transaction_ids": [tx1, tx2], "new_tags": ["perjalanan"]},
        )
        assert r_add.status_code == 200, r_add.text
        assert _tx_tag_names(user_a, tx1) == ["perjalanan"]
        assert "perjalanan" in _tx_tag_names(user_a, tx2)

        # Look up tag id and remove it from both rows
        tags = owner_a.get("/api/tags").json()["tags"]
        trip_id = next(tag["id"] for tag in tags if tag["name"] == "perjalanan")

        # Movement leg also rejected for remove_tags
        r_mv_rem = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "remove_tags", "transaction_ids": [tx1, mv_tx_id], "tag_ids": [trip_id]},
        )
        assert r_mv_rem.status_code == 409
        assert r_mv_rem.json()["detail"]["code"] == "movement_leg_not_editable"

        r_rem = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "remove_tags", "transaction_ids": [tx1, tx2], "tag_ids": [trip_id]},
        )
        assert r_rem.status_code == 200, r_rem.text
        assert _tx_tag_names(user_a, tx1) == []
        assert "perjalanan" not in _tx_tag_names(user_a, tx2)

        # Mark reviewed works on movement legs too
        r_mv_rev = owner_a.post(
            "/api/transactions/bulk",
            json={"action": "mark_reviewed", "transaction_ids": [mv_tx_id]},
        )
        assert r_mv_rev.status_code == 200, r_mv_rev.text
