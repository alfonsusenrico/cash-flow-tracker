"""Shares of a shared bill: the documented examples, and random bills that must always add up."""
import random

import pytest

from app.services.split_shares import EQUAL, ORDERED, Charge, Line, split_bill


def owed(result):
    assert result.problems == ()
    return {person: share.total for person, share in result.shares.items()}


def test_tax_follows_what_each_person_ordered():
    result = split_bill(111_000, "a", ["a", "b"], [Line(60_000, {"a": 1}), Line(40_000, {"b": 1})],
                        [Charge(11_000, ORDERED)])
    assert owed(result) == {"a": 66_600, "b": 44_400}
    assert result.shares["b"].lines == {1: 40_000}
    assert result.shares["b"].fees == 4_400


def test_the_payer_takes_the_rounding():
    result = split_bill(100_000, "c", ["a", "b", "c"], [Line(100_000, {})], [])
    assert owed(result) == {"a": 33_333, "b": 33_333, "c": 33_334}


def test_a_payer_outside_the_bill_leaves_the_rounding_to_the_others():
    result = split_bill(100_000, "payer", ["a", "b", "c"], [Line(100_000, {})], [])
    assert owed(result) == {"a": 33_334, "b": 33_333, "c": 33_333}


def test_quantities_are_weights():
    result = split_bill(15_000, "a", ["a", "b"], [Line(15_000, {"a": 2, "b": 1})], [])
    assert owed(result) == {"a": 10_000, "b": 5_000}


def test_an_item_nobody_is_named_on_belongs_to_everyone():
    result = split_bill(None, "a", ["a", "b"], [Line(30_000, {}), Line(10_000, {"b": 1})], [])
    assert owed(result) == {"a": 15_000, "b": 25_000}


def test_equal_charges_skip_a_person_without_items():
    result = split_bill(40_000, "c", ["a", "b", "c"], [Line(10_000, {"a": 1}), Line(20_000, {"b": 1})],
                        [Charge(10_000, EQUAL)])
    assert owed(result) == {"a": 15_000, "b": 25_000, "c": 0}


def test_discount_is_taken_off_by_what_was_ordered():
    result = split_bill(80_000, "a", ["a", "b"], [Line(75_000, {"a": 1}), Line(25_000, {"b": 1})],
                        [Charge(-20_000, ORDERED)])
    assert owed(result) == {"a": 60_000, "b": 20_000}


def test_included_tax_is_not_added_again():
    result = split_bill(111_000, "a", ["a", "b"], [Line(111_000, {})], [Charge(11_000, ORDERED, included=True)])
    assert sum(owed(result).values()) == 111_000


def test_a_missing_total_is_what_the_bill_adds_up_to():
    result = split_bill(None, "a", ["a"], [Line(10_000, {})], [Charge(1_000, ORDERED)])
    assert (result.total, result.difference, owed(result)) == (11_000, 0, {"a": 11_000})


@pytest.mark.parametrize("arguments,problem,gap", [
    ((110_000, "a", ["a"], [Line(100_000, {})], []), "difference", 10_000),
    ((None, "a", ["a"], [], []), "no_lines", 0),
    ((100, "a", [], [Line(100, {})], []), "no_members", 0),
    ((100, None, ["a"], [Line(100, {})], []), "payer_missing", 0),
    ((None, "a", ["a"], [Line(100, {})], [Charge(-100, ORDERED)]), "total_not_positive", 0),
    ((9_000, "a", ["a", "b"], [Line(1_000, {"a": 1}), Line(18_000, {"b": 1})], [Charge(-10_000, EQUAL)]), "negative_share", 0),
])
def test_an_incomplete_bill_names_its_problem_and_has_no_shares(arguments, problem, gap):
    result = split_bill(*arguments)
    assert problem in result.problems
    assert result.difference == gap
    assert result.shares == {}


def test_random_bills_always_add_up():
    rng = random.Random(63)
    for _ in range(3_000):
        members = [f"p{index}" for index in range(rng.randint(1, 8))]
        payer = rng.choice([*members, "outside"])
        lines = [
            Line(rng.randint(0, 400_000),
                 {person: rng.randint(1, 4) for person in rng.sample(members, rng.randint(0, len(members)))})
            for _ in range(rng.randint(1, 12))
        ]
        items = sum(line.amount for line in lines)
        charges = [Charge(rng.randint(0, 60_000), rng.choice([ORDERED, EQUAL]), rng.random() < 0.2) for _ in range(3)]
        charges.append(Charge(-rng.randint(0, items // 2), ORDERED))
        result = split_bill(None, payer, members, lines, charges)
        if result.problems:
            assert result.problems == ("total_not_positive",)
            continue
        assert sum(share.total for share in result.shares.values()) == result.total
        for share in result.shares.values():
            assert share.total >= 0
            assert sum(share.lines.values()) + share.fees == share.total
