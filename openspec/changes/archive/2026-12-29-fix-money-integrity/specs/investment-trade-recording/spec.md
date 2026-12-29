# Spec Delta: investment-trade-recording

## ADDED Requirements

### Requirement: Deleting a Trade Reverses Its Position
Deleting a recorded trade SHALL remove both ledger legs and reverse its units in one operation. A deleted purchase SHALL take its units off and return the average price to its earlier value when no later purchase or edit changed the position, and otherwise remove its weighted contribution. A deleted sale SHALL add its units back and leave the average price unchanged.

#### Scenario: Latest purchase deleted
- **GIVEN** a position of 1,000 units at an average of Rp 3.340, then a purchase of 600 units at Rp 3.200
- **WHEN** the owner deletes that purchase
- **THEN** the position SHALL hold 1,000 units at Rp 3.340 and the funding account SHALL have Rp 1.920.000 back

#### Scenario: Earlier purchase deleted
- **GIVEN** purchases of 100 units at Rp 1.000 and then 100 units at Rp 2.000
- **WHEN** the owner deletes the first
- **THEN** the position SHALL hold 100 units at an average of Rp 2.000

#### Scenario: Sale deleted
- **GIVEN** a position of 500 units at Rp 1.000 after a sale of 200 units
- **WHEN** the owner deletes the sale
- **THEN** the position SHALL hold 700 units at Rp 1.000 and the proceeds SHALL leave the funding account

#### Scenario: Trade recorded from a broker notification
- **WHEN** the owner deletes a trade that a broker notification recorded
- **THEN** its units and average price SHALL be reversed in the same way

### Requirement: Trades That Cannot Be Reversed Are Kept
The system SHALL refuse to delete a trade with 409 and change nothing when the reversal would make the units negative or cannot be computed (`trade_not_reversible`), or when the trade was recorded before trade facts were stored (`trade_facts_missing`). The message SHALL tell the owner to record the opposite trade. The system SHALL NOT estimate units.

#### Scenario: Purchased units already sold
- **GIVEN** a purchase of 100 units followed by a sale of 80 units
- **WHEN** the owner deletes the purchase
- **THEN** the request SHALL be refused with `trade_not_reversible`, and both trades, the units and the balances SHALL be unchanged

#### Scenario: Trade without stored facts
- **WHEN** the owner deletes a trade recorded before trade facts existed
- **THEN** the request SHALL be refused with `trade_facts_missing` and nothing SHALL change

### Requirement: Trades Are Not Edited as Movements
Editing a recorded trade through the internal movement contract SHALL be refused with `investment_trade_required`, whichever accounts the request names.

#### Scenario: Trade redirected to two cash accounts
- **WHEN** a client edits a trade's movement and names two bank accounts
- **THEN** the request SHALL be refused and the legs, units and balances SHALL be unchanged

### Requirement: Broker Sales Above the Owned Units Wait for Review
A settled broker notification that reports a sale of more units than the position holds SHALL wait for review with `broker_units_exceeded`. It SHALL record no ledger row and SHALL NOT change the position.

#### Scenario: Notification sells more than owned
- **GIVEN** a position of 300 units
- **WHEN** a broker notification reports a sale of 5 lots
- **THEN** the event SHALL wait for review with `broker_units_exceeded`, the position SHALL hold 300 units and no movement SHALL exist
