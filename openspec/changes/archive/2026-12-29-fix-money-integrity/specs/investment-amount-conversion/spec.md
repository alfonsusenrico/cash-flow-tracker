# Spec Delta: investment-amount-conversion

## MODIFIED Requirements

### Requirement: Unit-tracked mutual fund conversion to amount tracking
The system SHALL let the owner convert an owned, active, leaf mutual-fund product that records units into an amount-tracked product, once and only by explicit request.

#### Scenario: Required behavior and constraints
- **WHEN** an owner explicitly converts a unit-tracked mutual fund to amount tracking
- **THEN** the following required behavior and constraints hold:

  The system SHALL let the owner convert an owned, active, leaf mutual-fund product that records units into an amount-tracked product, once and only by explicit request. The conversion SHALL carry over the current value as units multiplied by the last price (or the product's ledger balance when no price exists), and the invested cost as units multiplied by the average buy price, else the positive opening balance, else unknown. A product with zero units SHALL carry over value zero and invested cost zero. After conversion the product SHALL record no units or per-unit average, SHALL be eligible for amount top-ups and amount valuation, and SHALL no longer accept unit trades.

#### Scenario: Product keeps its value and cost
- **WHEN** the owner converts a product holding 2,871.1295 units with last price 1,994.18 and average buy price 1,922.1773
- **THEN** the product reports value Rp5.725.549, invested cost Rp5.518.820, no units, and amount tracking

#### Scenario: Converted product accepts a top-up
- **WHEN** the owner records a Rp112.590 top-up into a converted product
- **THEN** the product's value and invested cost each increase by Rp112.590

#### Scenario: Ineligible product is refused
- **WHEN** the owner requests conversion of a stock, gold, parent, archived, already amount-tracked, or unit-free product, or of another user's product
- **THEN** the request is rejected with a stable error code and no account changes

#### Scenario: Sold-out product converts at zero
- **GIVEN** a mutual fund with 0 units, no price and an opening balance of Rp 500.000
- **WHEN** the owner converts it
- **THEN** its value and invested cost SHALL both be Rp 0
