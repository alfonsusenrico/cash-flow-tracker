# Spec Delta: idempotent-public-transactions

## MODIFIED Requirements

### Requirement: Idempotent Transaction Ingestion via Public API
The application SHALL provide an idempotent, public-standard `POST /api/transactions` endpoint allowing authenticated clients (companion apps, bots, scripts) to create transactions with optional idempotency enforcement.

#### Scenario: Required behavior and constraints
- **WHEN** an authenticated client creates or retries a transaction through the public API
- **THEN** the following required behavior and constraints hold:

  The application SHALL provide an idempotent, public-standard `POST /api/transactions` endpoint allowing authenticated clients (companion apps, bots, scripts) to create transactions with optional idempotency enforcement:
  1. If an `idempotency_key` is supplied and matches an existing transaction of the same owner that was created by the same request, the server SHALL answer HTTP 200 with that transaction's `transaction_id`, `amount`, `type` and `idempotent: true`, without creating a duplicate record. If the key matches but the request differs, the server SHALL answer HTTP 409 with `idempotency_mismatch` and record nothing.
  2. If `idempotency_key` is not supplied or matches no transaction of the owner, the server SHALL persist the new transaction and answer HTTP 200 with `ok: true` and the new `transaction_id`.
  3. The server SHALL reject payloads where `amount <= 0` with HTTP 422.
  4. The server SHALL reject payloads with an invalid `type` (must be `expense` or `income`; `transfer` is not a transaction type) with HTTP 422.
  5. An internal transfer SHALL be recorded through `POST /api/movements`. A request that is not an investment trade and gives `target_account_id` or `target_account_name` SHALL create no transaction; when the target is one of the owner's accounts, the server SHALL answer HTTP 400.

#### Scenario: Submitting duplicate transaction with same idempotency key
- **WHEN** client posts a transaction with `idempotency_key = "abc_123"` that was previously committed
- **THEN** server returns HTTP 200 with the previously created transaction and does not insert a new row in `transactions`

#### Scenario: Submitting invalid amount
- **WHEN** client posts a transaction with `amount = 0` or `amount = -5000`
- **THEN** server returns HTTP 422 Unprocessable Entity with validation details

#### Scenario: Creating a new transaction
- **WHEN** client posts a valid expense with an `idempotency_key` it has not used before
- **THEN** server returns HTTP 200 with `ok: true` and the new `transaction_id`, and exactly one row exists for that key

#### Scenario: Transfer type or target account
- **WHEN** client posts `type = "transfer"`, or an expense with `target_account_id` that is not an investment trade
- **THEN** server returns HTTP 422 for the type or HTTP 400 for the target account, and records nothing

#### Scenario: Reusing a key for a different request
- **GIVEN** an expense of Rp 45.000 recorded with the key "abc_123"
- **WHEN** the client posts an expense of Rp 54.000 with the same key
- **THEN** the server returns HTTP 409 with `idempotency_mismatch` and the ledger keeps one expense of Rp 45.000

#### Scenario: Same key sent twice at once
- **WHEN** two identical requests with the same new key arrive at the same time
- **THEN** both return HTTP 200 with the same `transaction_id` and one transaction exists

#### Scenario: Retrying an owner-edited transaction
- **GIVEN** a transaction recorded with a key and then renamed by the owner
- **WHEN** the original request is repeated
- **THEN** the server returns that transaction with `idempotent: true` and keeps the owner's name

## ADDED Requirements

### Requirement: Repeated Trades Return the Original Trade
Repeating an investment trade with the same `idempotency_key` SHALL return the original `transaction_id` and `movement_id` with `idempotent: true` and SHALL NOT change cash, units or average price again. The same key with a different request SHALL be refused with HTTP 409 `idempotency_mismatch`.

#### Scenario: Trade retried after a lost response
- **GIVEN** a purchase of 100 units recorded with a key
- **WHEN** the same request is repeated
- **THEN** the server returns HTTP 200 with the original `movement_id` and the position holds 100 units

#### Scenario: Key reused for another quantity
- **WHEN** the key is reused for a purchase of 200 units
- **THEN** the server returns HTTP 409 with `idempotency_mismatch` and the position is unchanged

### Requirement: Web Saves Carry One Retry Identifier per Intent
Recording an expense, income, movement, debt payment, trade or top-up on the web SHALL send an `idempotency_key`. Retrying the unchanged form SHALL send the same key and the same time. A changed form, a successful save or a newly opened dialog SHALL use a new key.

#### Scenario: Saving again after a lost response
- **GIVEN** the server recorded an expense and its response was lost
- **WHEN** the owner saves the unchanged form again
- **THEN** the form SHALL report success and one expense SHALL exist

#### Scenario: Correcting the amount after a failure
- **WHEN** a save fails and the owner changes the amount before saving again
- **THEN** the second request SHALL carry a different key
