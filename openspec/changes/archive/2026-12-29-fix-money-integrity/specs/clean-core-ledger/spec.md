# Spec Delta: clean-core-ledger

## ADDED Requirements

### Requirement: Value of Sold-Out and Unit-Less Holdings
An investment holding with zero units SHALL be worth Rp 0 with no cost and no gain. A holding with an instrument symbol and no recorded units SHALL be valued at its ledger balance, because its price is per unit. A holding with neither units nor symbol SHALL keep its manually entered total. Account lists, net worth, Beranda and goals SHALL use the same figure.

#### Scenario: Position sold out
- **GIVEN** a stock with 0 units and a last price of Rp 3.340
- **WHEN** accounts, net worth and a goal linked to it are read
- **THEN** its value SHALL be Rp 0, its gain Rp 0, and it SHALL add nothing to any total

#### Scenario: Symbol without units
- **GIVEN** a product with an instrument symbol, no units, a price of Rp 1.500 and a ledger balance of Rp 2.000.000
- **WHEN** accounts are read
- **THEN** its value SHALL be Rp 2.000.000

#### Scenario: Manually valued product
- **GIVEN** a deposit without units or symbol, valued by the owner at Rp 10.450.000
- **WHEN** accounts are read
- **THEN** its value SHALL be Rp 10.450.000

### Requirement: Value Updates Need Units When Priced per Unit
Updating the value of a holding that has zero units, or a symbol and no units, SHALL be refused with 409 `valuation_units_required` and SHALL change nothing.

#### Scenario: Value update on a sold-out stock
- **WHEN** the owner enters a new total value for a stock with 0 units
- **THEN** the request SHALL be refused and the last price SHALL be unchanged
