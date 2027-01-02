"""Which typed purchases explain money set aside for a credit bill (ask-purchase-behind-set-aside D3).

Pure rules, no database: a link is made without asking only when exactly one purchase, or exactly one
combination of two or three, equals the amount.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from itertools import combinations, islice

# Most days the owner types the purchase before moving the money; the other way round it follows quickly.
DAYS_BEFORE = timedelta(days=7)
DAYS_AFTER = timedelta(days=2)
# An amount this close is the same purchase with a rounded transfer, and this little left over is not a purchase.
NEAR_AMOUNT = 1_000
COMBINATION_SIZES = (2, 3)
# Enough for any real week; it bounds the combinations tried while the owner waits for a save.
PURCHASE_LIMIT = 40


@dataclass(frozen=True)
class Purchase:
    id: str
    amount: int
    moment: datetime


def in_window(moved_at: datetime, bought_at: datetime) -> bool:
    return moved_at - DAYS_BEFORE <= bought_at <= moved_at + DAYS_AFTER


def explaining_purchases(amount: int, moved_at: datetime, purchases: list[Purchase]) -> list[Purchase]:
    """The purchases that explain `amount` exactly, or none when nothing does or more than one answer fits."""
    near = [item for item in purchases if in_window(moved_at, item.moment) and item.amount <= amount]
    near.sort(key=lambda item: abs(item.moment - moved_at))
    near = near[:PURCHASE_LIMIT]
    single = [item for item in near if item.amount == amount]
    if single:
        return single if len(single) == 1 else []
    fitting = (group for size in COMBINATION_SIZES for group in combinations(near, size)
               if sum(item.amount for item in group) == amount)
    found = list(islice(fitting, 2))
    return list(found[0]) if len(found) == 1 else []


def near_purchases(amount: int, moved_at: datetime, purchases: list[Purchase]) -> list[Purchase]:
    """Purchases the owner may have rounded to this amount, nearest first."""
    near = [item for item in purchases
            if in_window(moved_at, item.moment) and abs(item.amount - amount) <= NEAR_AMOUNT]
    return sorted(near, key=lambda item: (abs(item.amount - amount), abs(item.moment - moved_at), item.id))
