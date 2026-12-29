"""Who owes what on a shared bill (split-bill D5): exact arithmetic, no database, no model.

Every line is divided over its people by weight and every charge follows what each person ordered or is spread
equally. Shares stay exact fractions until the end, when they become whole rupiah that add up to the bill.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from fractions import Fraction

TAX, SERVICE, DELIVERY, DISCOUNT, OTHER = "tax", "service", "delivery", "discount", "other"
CHARGE_KINDS = (TAX, SERVICE, DELIVERY, DISCOUNT, OTHER)
ORDERED, EQUAL = "ordered", "equal"
DEFAULT_SPREAD = {TAX: ORDERED, SERVICE: ORDERED, DISCOUNT: ORDERED, DELIVERY: EQUAL, OTHER: EQUAL}


@dataclass(frozen=True)
class Line:
    amount: int
    # Person to weight; empty means everyone in the bill shares it equally.
    weights: dict[str, int]


@dataclass(frozen=True)
class Charge:
    amount: int
    spread: str
    included: bool = False


@dataclass
class Share:
    """`lines` holds the person's rupiah per line position, for display; `total` is what they owe."""

    total: int = 0
    lines: dict[int, int] = field(default_factory=dict)
    fees: int = 0


@dataclass(frozen=True)
class Split:
    """`shares` is empty while `problems` is not; `difference` is the printed total less what the bill adds up to."""

    problems: tuple[str, ...]
    # The printed total, or what the bill adds up to when none is given.
    total: int
    difference: int
    shares: dict[str, Share]


def computed_total(lines: list[Line], charges: list[Charge]) -> int:
    return sum(line.amount for line in lines) + sum(charge.amount for charge in charges if not charge.included)


def split_bill(printed_total: int | None, payer: str | None, members: list[str], lines: list[Line],
               charges: list[Charge]) -> Split:
    """`members` are the people who share the bill; the payer need not be one of them."""
    computed = computed_total(lines, charges)
    total = computed if printed_total is None else printed_total
    gap = total - computed
    problems = []
    if not lines:
        problems.append("no_lines")
    elif gap:
        problems.append("difference")
    elif total <= 0:
        problems.append("total_not_positive")
    if not members:
        problems.append("no_members")
    if payer is None:
        problems.append("payer_missing")
    if problems:
        return Split(tuple(problems), total, gap, {})

    ordered, exact = _exact_shares(members, lines, charges)
    if any(amount < 0 for amount in exact.values()):
        return Split(("negative_share",), total, gap, {})
    totals = _whole_rupiah(total, payer, members, exact)
    shares = {}
    for person in members:
        parts = {index: round(amount) for index, amount in ordered[person].items()}
        # What a person sees always adds up to their total: the rounding sits in the fees, else in their largest line.
        rest = totals[person] - sum(parts.values())
        if parts and rest and all(charge.included or not charge.amount for charge in charges):
            parts[max(parts, key=parts.__getitem__)] += rest
            rest = 0
        shares[person] = Share(totals[person], parts, rest)
    return Split((), total, gap, shares)


def _exact_shares(members: list[str], lines: list[Line], charges: list[Charge]):
    ordered: dict[str, dict[int, Fraction]] = {person: {} for person in members}
    for index, line in enumerate(lines):
        weights = line.weights or dict.fromkeys(members, 1)
        weight = sum(weights.values())
        for person, own in weights.items():
            ordered[person][index] = Fraction(line.amount * own, weight)
    subtotal = {person: sum(parts.values(), Fraction(0)) for person, parts in ordered.items()}
    # Only people with an item share in the charges.
    eaters = [person for person in members if ordered[person]]
    everything = sum(subtotal.values())
    exact = dict(subtotal)
    for charge in charges:
        if charge.included:
            continue
        for person in eaters:
            if charge.spread == ORDERED and everything:
                exact[person] += charge.amount * subtotal[person] / everything
            else:
                exact[person] += Fraction(charge.amount, len(eaters))
    return ordered, exact


def _whole_rupiah(total: int, payer: str, members: list[str], exact: dict[str, Fraction]) -> dict[str, int]:
    """Whole rupiah that add up to `total`: the payer absorbs the rounding, else the largest fractions do."""
    whole = {person: int(exact[person]) for person in members}
    rest = total - sum(whole.values())
    if exact.get(payer):
        whole[payer] += rest
        return whole
    by_fraction = sorted(members, key=lambda person: exact[person] - whole[person], reverse=True)
    for person in by_fraction[:rest]:
        whole[person] += 1
    return whole
