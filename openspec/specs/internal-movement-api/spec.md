# internal-movement-api Specification

## Purpose
Record a move of money between the owner's own accounts as one atomic pair of linked expense and income legs that never counts as spending or income.

## Requirements

### Requirement: Internal Movement Endpoint
The system SHALL expose `POST /api/movements` accepting `{ source_account_id: UUID, target_account_id: UUID, amount: integer, notes?: string, date?: ISO8601 }` or account names. The endpoint SHALL atomically insert 2 transactions: first an expense row on source_account_id, second an income row on target_account_id, both in the owner's movement system category (key `internal_movement`) of the matching kind, whatever its name. The endpoint SHALL reject same source and target with 400.

#### Scenario: Create an internal movement
- **WHEN** `POST /api/movements` is called with source account A and target account B for amount 500000
- **THEN** 2 transactions are created: expense on account A and income on account B, both categorized in the movement system category ("Internal Movement" for a seeded owner)
- **AND** response returns `{ ok: true, expense_transaction_id: <uuid>, income_transaction_id: <uuid> }`

#### Scenario: Renamed movement category
- **GIVEN** the owner renamed both movement categories to "Transfer"
- **WHEN** `POST /api/movements` is called for amount 500000
- **THEN** both legs SHALL be filed in "Transfer", and no new "Internal Movement" category SHALL be created

#### Scenario: Same source and target rejected
- **WHEN** `POST /api/movements` is called with identical source and target account IDs
- **THEN** response status code is 400 with an error detail message

### Requirement: Internal Movement Excluded from P&L
Any query computing living expenses or cycle income in `GET /api/pulse`, `GET /api/insights`, or dashboard aggregation SHALL exclude transactions whose category carries the system key `internal_movement`, whatever the category is named.

#### Scenario: Internal movement excluded from pulse
- **WHEN** internal movement transactions exist
- **THEN** `GET /api/pulse` does not count them in today_spent or cycle_spent

#### Scenario: Excluded after a rename
- **GIVEN** the movement categories are renamed "Transfer"
- **WHEN** `GET /api/pulse` and the dashboard overview are requested
- **THEN** movement legs SHALL still count in neither spending nor income

### Requirement: Transfer Transaction Type Rejected
The single-row `transfer` transaction type SHALL NOT exist. `type = 'transfer'` SHALL be rejected by transaction creation and update endpoints.

#### Scenario: Reject transfer type
- **WHEN** `POST /api/transactions` is called with `type = "transfer"`
- **THEN** the request is rejected with 422 Unprocessable Entity

### Requirement: Repeated Movements Return the Original Movement
`POST /api/movements` SHALL accept an optional `idempotency_key` of up to 64 characters. Repeating the same request with the same key SHALL return the original movement with `idempotent: true` and record nothing, for a key of any accepted length. The same key with a different request SHALL be refused with HTTP 409 `idempotency_mismatch`.

#### Scenario: Longest accepted key repeated
- **GIVEN** a movement recorded with a 64-character key
- **WHEN** the same request is repeated
- **THEN** the server returns HTTP 200 with the original `movement_id` and one movement exists

#### Scenario: Keys that differ only at the end
- **WHEN** two different movements use 64-character keys that differ only in the last character
- **THEN** both SHALL be recorded

#### Scenario: Movement key reused for another amount
- **WHEN** a key is reused with a different amount
- **THEN** the server returns HTTP 409 with `idempotency_mismatch` and records nothing

### Requirement: Unnamed Movements Are Named by Destination
A movement recorded or edited through `/api/movements` without a name SHALL be named by its destination in the owner's language, "Pindah saldo ke {bank · pocket}" or "Transfer to {bank · pocket}", on both legs, as movements from notifications and typed entries are. A name the owner typed SHALL be kept. When an edit changes the destination and sends back the generated name of the old one, the name SHALL be generated again and the edit SHALL NOT count as the owner renaming the movement.

#### Scenario: Move recorded without a name
- **WHEN** `POST /api/movements` moves money into the pocket "Tabungan" of "Jago" with no name or only spaces
- **THEN** both legs SHALL be named "Pindah saldo ke Jago · Tabungan" for an Indonesian account

#### Scenario: Typed name kept
- **GIVEN** a movement named "Jatah bulanan"
- **WHEN** its destination is changed and the name is sent unchanged
- **THEN** both legs SHALL still be named "Jatah bulanan"

#### Scenario: Generated name follows a new destination
- **GIVEN** a movement named "Pindah saldo ke Jago · Tabungan" by the system
- **WHEN** its destination is changed to "BCA Harian" and the name is sent unchanged
- **THEN** both legs SHALL be named "Pindah saldo ke BCA Harian" and no owner rename SHALL be recorded

#### Scenario: Earlier unnamed moves
- **GIVEN** movements stored as "Internal Movement" before this change
- **WHEN** the database is migrated
- **THEN** both legs SHALL carry the generated name, and every other movement SHALL be unchanged
