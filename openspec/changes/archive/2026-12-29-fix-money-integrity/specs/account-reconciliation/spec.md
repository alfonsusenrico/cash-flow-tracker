# Spec Delta: account-reconciliation

## ADDED Requirements

### Requirement: Valued Accounts Are Not Reconciled as Cash
An account whose shown balance is a market or manual valuation SHALL NOT be adjusted to an actual balance. `GET /api/accounts` SHALL return `balance_source` as `ledger` or `valuation` for each account. Both reconcile endpoints SHALL refuse a valued account with 409 `valued_account_not_reconcilable` and write nothing, and the web SHALL NOT offer "Sesuaikan saldo" for it. Cash accounts, including a broker's cash account, SHALL stay eligible.

#### Scenario: Stock left out of the batch dialog
- **GIVEN** a broker's cash account and a stock valued from its price
- **WHEN** the owner opens "Sesuaikan banyak saldo"
- **THEN** the cash account SHALL be listed and the stock SHALL NOT

#### Scenario: Server refuses a valued account
- **GIVEN** a stock with ledger balance Rp 1.000.000 and market value Rp 1.200.000
- **WHEN** a client reconciles it to Rp 1.200.000 alone or in a batch with a cash account
- **THEN** the request SHALL be refused with `valued_account_not_reconcilable` and no adjustment SHALL be recorded for either account

#### Scenario: Flagged holding shows no action
- **GIVEN** a stock valued from its price with `reconciliation_required = true`
- **WHEN** the owner opens `/accounts`
- **THEN** its tile and detail SHALL show "Perlu dicocokkan" as a label without an action

### Requirement: Parents With Pockets Are Not Reconciled Directly
`POST /api/accounts/{id}/reconcile` SHALL refuse an account that has active pockets with 409 `account_has_pockets` and write nothing. An account whose pockets are all archived SHALL stay eligible.

#### Scenario: Parent with an active pocket
- **WHEN** a client reconciles a bank account that has an active pocket
- **THEN** the request SHALL be refused with `account_has_pockets` and the parent and pocket balances SHALL be unchanged
