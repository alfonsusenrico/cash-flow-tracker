"""Replay of one owner's recorded arrivals: how many would complete themselves, be asked about or wait.

Read only. Each arrival is decided from the choices before it, as if this release had been running. Prints counts
and nothing else: no names, amounts, dates or ids. The balance of the source is not checked, because past
balances are not stored, so the completed count is an upper limit.

    DATABASE_URL=… PYTHONPATH=backend python3 scripts/verify/arrival_replay.py <user id>
"""

from __future__ import annotations

import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "backend"))

from app.services.arrival_sources import (  # noqa: E402
    EXTERNAL, REPORTED, arrival_rows, arrival_signature, row_choice, source_accounts,
)
from app.services.pocket_learning import decide  # noqa: E402

ROW_LIMIT = 5000


def replay(cur, user_id: str) -> Counter:
    """Counts per outcome; `right` and `wrong` compare a completed arrival with what the owner chose."""
    counts: Counter = Counter()
    history: dict[tuple, list] = {}
    for row in reversed(arrival_rows(cur, user_id, limit=ROW_LIMIT)):
        choice = row_choice(row)
        if choice is None:
            continue
        receiving = str(row["receiving_account_id"])
        key = (receiving, arrival_signature(row))
        accounts = source_accounts(cur, user_id, receiving)
        earlier = [item for item in history.get(key, []) if item[0] in accounts or item[0] in {REPORTED, EXTERNAL}]
        decision = decide(earlier, auto_enabled=True)
        counts["arrivals"] += 1
        if not earlier or (decision.account_id == EXTERNAL and decision.auto):
            counts["as before"] += 1
        elif decision.account_id == REPORTED:
            counts["waits" if decision.auto else "as before"] += 1
        elif decision.auto:
            counts["completes"] += 1
            counts["right" if decision.account_id == choice[0] else "wrong"] += 1
        else:
            counts["asks"] += 1
            counts["first suggestion right"] += decision.account_id == choice[0]
        history.setdefault(key, []).insert(0, choice)
    return counts


def main(user_id: str) -> None:
    from app.db.pool import db_conn

    with db_conn() as conn, conn.cursor() as cur:
        cur.execute("SET TRANSACTION READ ONLY")
        counts = replay(cur, user_id)
    for name in ("arrivals", "as before", "waits", "asks", "first suggestion right", "completes", "right", "wrong"):
        print(f"{name}: {counts[name]}")


if __name__ == "__main__":
    main(sys.argv[1])
