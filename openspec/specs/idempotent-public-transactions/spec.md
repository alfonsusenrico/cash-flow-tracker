# idempotent-public-transactions Specification

## Purpose
Provides an idempotent, public-standard API contract for transaction creation by authenticated companion applications, external automations, and bots.

## Requirements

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

### Requirement: Name-Based Entity Resolution on Transaction Creation
The `POST /api/transactions` and `POST /api/movements` endpoints SHALL accept human-readable entity names in lieu of database UUIDs and SHALL resolve a name only to exactly one of the requesting owner's active entities, never guessing and never creating one.

#### Scenario: Required behavior and constraints
- **WHEN** a transaction or movement request identifies entities by their names
- **THEN** the following required behavior and constraints hold:

  The endpoints SHALL accept human-readable entity names in lieu of database UUIDs:
  1. `POST /api/transactions` SHALL accept `account_name` when `account_id` is omitted, `target_account_name` for an investment trade's position when `target_account_id` is omitted, and `category_name` when `category_id` is omitted. `POST /api/movements` SHALL accept `source_account_name` and `target_account_name` when the matching id is omitted. An id, when supplied, SHALL take precedence over a name.
  2. A name SHALL match an account or category only when it equals that entity's name after trimming, collapsing repeated whitespace and ignoring letter case. An account SHALL also match when the name equals its instrument symbol, with or without the exchange suffix (for example `BBRI` or `BBRI.JK`). Substring, synonym and similarity matches SHALL NOT resolve a name.
  3. Only the requesting owner's non-archived accounts and categories SHALL be considered. Another owner's entities and archived entities SHALL never match and SHALL never appear as candidates.
  4. When a parent account and a pocket both match, the single matching pocket SHALL be chosen. A matched parent with pockets SHALL still be routed to its default pocket.
  5. When a category name matches both an expense and an income category, the one whose kind equals the transaction type SHALL be chosen. A resolved category whose kind differs from the transaction type SHALL be rejected with HTTP 400, except for an investment trade, as for `category_id`.
  6. When no entity matches, or more than one remains, the server SHALL return HTTP 422 with `detail.code` `account_name_unresolved` or `category_name_unresolved`, `detail.field` naming the request field, `detail.reason` `not_found` or `ambiguous`, a message, and up to 5 `candidates` (id and name; for accounts also the parent name; for categories also the kind): the matching entities when ambiguous, or the owner's closest names when not found.
  7. Name resolution SHALL NOT create, rename or modify any account, pocket or category, and an unresolved request SHALL NOT create a transaction.

#### Scenario: Creating a transfer using account names
- **WHEN** a client posts to `POST /api/movements` with `source_account_name = "  bca   HARIAN "`, `target_account_name = "Dana Darurat"` and `amount = 500000`, and the owner has the account "BCA Harian" and the pocket "Dana Darurat"
- **THEN** the server records one internal movement whose expense leg is on "BCA Harian" and whose income leg is on "Dana Darurat"

#### Scenario: Missing target account on transfer
- **WHEN** a client posts to `POST /api/movements` without `target_account_id` or `target_account_name`
- **THEN** the server returns HTTP 422 and records nothing

#### Scenario: Pocket preferred over a parent with the same name
- **GIVEN** an owner with a top-level account "Tabungan" and a pocket "tabungan" under "Bank Jago"
- **WHEN** a client posts an expense with `account_name = "Tabungan"`
- **THEN** the expense SHALL be recorded on the pocket

#### Scenario: Ambiguous account name
- **GIVEN** an owner with the pockets "Cadangan" under "Bank Jago" and "CADANGAN" under "Blu Contoh"
- **WHEN** a client posts an expense with `account_name = "cadangan"`
- **THEN** the server SHALL return HTTP 422 with `code = "account_name_unresolved"`, `reason = "ambiguous"` and both pockets as candidates with their parent names
- **AND** no transaction, account or category SHALL be created

#### Scenario: Unknown account name returns candidates
- **GIVEN** an owner with the account "BCA Harian" and no account named "BCA"
- **WHEN** a client posts an expense with `account_name = "BCA"`
- **THEN** the server SHALL return HTTP 422 with `reason = "not_found"` and "BCA Harian" among the candidates
- **AND** no account or pocket SHALL be created

#### Scenario: Unknown category name is not created
- **WHEN** a client posts an expense with `category_name = "Kopi Sore"` and the owner has no such category
- **THEN** the server SHALL return HTTP 422 with `code = "category_name_unresolved"` and SHALL NOT create the category

#### Scenario: Another owner's account is never matched
- **GIVEN** another owner has an account "Rekening Rahasia" and the requesting owner has none
- **WHEN** the requesting owner posts an expense with `account_name = "Rekening Rahasia"`
- **THEN** the server SHALL return HTTP 422 with `reason = "not_found"` and the other owner's account SHALL NOT appear among the candidates

#### Scenario: Instrument symbol identifies a position
- **GIVEN** an owner with the investment position "BBRI Stock" whose instrument symbol is `BBRI.JK`
- **WHEN** a client posts a buy trade with `target_account_name = "BBRI"`
- **THEN** the trade SHALL be recorded against "BBRI Stock"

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
