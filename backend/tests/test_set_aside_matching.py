"""Which typed purchases explain money set aside (ask-purchase-behind-set-aside D3). Synthetic amounts."""
from datetime import datetime, timedelta, timezone

import pytest

from app.services.set_aside_matching import (
    PURCHASE_LIMIT, Purchase, explaining_purchases, near_purchases,
)

MOVED = datetime(2026, 9, 28, 10, 0, tzinfo=timezone.utc)


def bought(*items):
    return [Purchase(f"p{index}", amount, MOVED - timedelta(days=days)) for index, (amount, days) in enumerate(items)]


def explained(amount, *items):
    return sorted(item.amount for item in explaining_purchases(amount, MOVED, bought(*items)))


@pytest.mark.parametrize("amount,items,expected", [
    (48_000, [(48_000, 0)], [48_000]),
    (48_000, [(48_001, 0)], []),
    (75_000, [(30_000, 0), (45_000, 1)], [30_000, 45_000]),
    (90_000, [(20_000, 0), (30_000, 0), (40_000, 2)], [20_000, 30_000, 40_000]),
    # Four purchases are not searched for: too many accidental sums.
    (100_000, [(10_000, 0), (20_000, 0), (30_000, 0), (40_000, 0)], []),
    # One purchase of the amount wins over two that happen to add up to it.
    (50_000, [(50_000, 0), (20_000, 0), (30_000, 0)], [50_000]),
    # Two purchases of the amount, or two combinations: the owner is asked.
    (48_000, [(48_000, 0), (48_000, 1)], []),
    (50_000, [(20_000, 0), (30_000, 0), (10_000, 0), (40_000, 0)], []),
    (60_000, [(20_000, 0), (40_000, 0), (10_000, 0), (30_000, 0)], []),
    (48_000, [], []),
])
def test_only_one_possible_explanation_is_accepted(amount, items, expected):
    assert explained(amount, *items) == expected


@pytest.mark.parametrize("days,expected", [(7, [48_000]), (7.01, []), (-2, [48_000]), (-2.01, [])])
def test_a_purchase_counts_from_a_week_before_to_two_days_after(days, expected):
    assert explained(48_000, (48_000, days)) == expected


def test_many_purchases_stay_quick():
    crowd = bought(*[(1_000 + index, 0) for index in range(500)])
    assert len(crowd) > PURCHASE_LIMIT
    started = datetime.now()
    explaining_purchases(10**9, MOVED, crowd)
    assert datetime.now() - started < timedelta(seconds=1)


def test_near_amounts_come_nearest_first():
    found = near_purchases(48_000, MOVED, bought((49_001, 0), (48_056, 0), (47_000, 0), (48_000, 9), (47_990, 1)))
    assert [item.amount for item in found] == [47_990, 48_056, 47_000]
