# account-reconciliation Specification

## Purpose
Allow users to reconcile tracked account balances with an actual balance and retain an auditable adjustment.

## Requirements

### Requirement: 1-Tap Account Balance Reconciliation
The application SHALL provide a `Sesuaikan Saldo` balance reconciliation action for every eligible account or pocket in `/accounts`, reachable from that item's labelled actions.

#### Scenario: Reconciling an account balance discrepancy
- **WHEN** the user inputs an actual balance of 10,000,000 IDR for an account currently tracking at 9,950,000 IDR
- **THEN** the backend updates the account balance to 10,000,000 IDR and creates an income adjustment transaction of 50,000 IDR dated today
- **AND** the adjustment SHALL belong to the income category "Penyesuaian Saldo".

#### Scenario: Reconciling negative balance discrepancy
- **WHEN** the user inputs an actual balance of 9,900,000 IDR for an account currently tracking at 9,950,000 IDR
- **THEN** the backend updates the account balance to 9,900,000 IDR and creates an expense adjustment transaction of 50,000 IDR labeled "Balance Adjustment"
- **AND** the adjustment SHALL belong to the expense category "Penyesuaian Saldo".

#### Scenario: Adjustments do not distort reports
- **GIVEN** an expense adjustment of 50,000 IDR in the current cycle
- **WHEN** the dashboard computes spending, Kakeibo allocation and safe-to-spend
- **THEN** the adjustment SHALL NOT be counted in any of them
- **AND** the account balance SHALL still reflect it.

#### Scenario: Existing uncategorised adjustments are migrated
- **GIVEN** a stored transaction with notes "Balance Adjustment (Reconciliation)", no category, no movement and no idempotency key
- **WHEN** the schema migration runs
- **THEN** the transaction SHALL move to the "Penyesuaian Saldo" category of its kind
- **AND** transactions with any other notes or an existing category SHALL NOT change.

#### Scenario: Required behavior and constraints
- **WHEN** an owner reconciles the recorded balance of an eligible account or pocket
- **THEN** the following required behavior and constraints hold:

  The application SHALL provide a `Sesuaikan Saldo` balance reconciliation action for every eligible account or pocket in `/accounts`, reachable from that item's labelled actions:
  1. The modal SHALL display the current tracked balance and provide an input for the user's actual real-world balance.
  2. The system SHALL display the calculated variance (e.g. `+15,000 IDR` or `-8,500 IDR`).
  3. Upon confirmation, the backend SHALL update the account balance to the actual amount and automatically generate an audit transaction labeled "Balance Adjustment" or custom user notes.

#### Scenario: Finding reconciliation in the redesigned hierarchy
- **WHEN** a user opens the actions for an eligible account or pocket on desktop or mobile
- **THEN** a clearly labelled `Sesuaikan Saldo` action opens the existing reconciliation flow for that exact item

### Requirement: Reconciliation Variance Preview
The reconciliation modal SHALL display the current tracked balance, provide an input for the user's actual real-world balance, and display the calculated variance (e.g. `+15,000 IDR` or `-8,500 IDR`).

#### Scenario: Variance shown before confirmation
- **GIVEN** an account tracking 9,950,000 IDR
- **WHEN** the user types an actual balance of 9,965,000 IDR in the reconciliation modal
- **THEN** the modal SHALL show the tracked balance and a variance of `+15,000 IDR` before anything is saved.

### Requirement: Reconciliation Audit Transaction
On confirmation, the backend SHALL update the account balance to the actual amount and generate an audit transaction labelled "Balance Adjustment" or with the user's custom notes.

#### Scenario: Custom notes label the adjustment
- **WHEN** the user confirms a reconciliation with the notes "Selisih bunga"
- **THEN** the account balance SHALL equal the actual amount
- **AND** the audit transaction SHALL carry the notes "Selisih bunga".

### Requirement: Penyesuaian Saldo System Category
The audit transaction SHALL use the user's balance-adjustment system category (key `balance_adjustment`, seeded name "Penyesuaian Saldo") of the matching kind (income or expense), whatever its current name. That category SHALL be excluded from budget, Kakeibo, spending and income reports, and SHALL carry no Kakeibo pillar. The system SHALL create the category when no category of that kind carries the key.

#### Scenario: Missing adjustment category is created
- **GIVEN** a user without an income "Penyesuaian Saldo" category
- **WHEN** the user reconciles an account upwards
- **THEN** the system SHALL create the income category "Penyesuaian Saldo" with key `balance_adjustment`, excluded from budget and without a pillar, and file the adjustment under it.

#### Scenario: Renamed adjustment category is reused
- **GIVEN** the user renamed the expense adjustment category to "Koreksi saldo"
- **WHEN** the user reconciles an account downwards
- **THEN** the adjustment SHALL be filed under "Koreksi saldo", and no new "Penyesuaian Saldo" category SHALL be created.

### Requirement: Recategorising an Adjustment
The system SHALL let the user recategorise an adjustment to an ordinary category when it represents real spending or income.

#### Scenario: Adjustment that was real spending
- **GIVEN** an expense adjustment of 50,000 IDR in "Penyesuaian Saldo"
- **WHEN** the user moves it to "Makanan & Minuman"
- **THEN** it SHALL count as spending in that category like any other expense.

### Requirement: Reconciliation-Required Account State
`GET /api/accounts` SHALL expose for each account whether it requires reconciliation (`reconciliation_required`), the reason, the notification event that caused it and the tracked discrepancy, without exposing notification payload text. Completing a successful balance reconciliation SHALL clear the state in the same database transaction as the balance-adjustment transaction.

#### Scenario: Clearing a notification discrepancy
- **WHEN** a user reconciles an account that was flagged after a settled notification exceeded its tracked balance
- **THEN** the adjustment transaction commits and the reconciliation-required state is cleared together

### Requirement: Reconciliation-Required Flag on the Accounts Page
The `/accounts` page SHALL show "Perlu dicocokkan", with an icon and text rather than colour alone, on every tile whose `reconciliation_required` is true, on desktop and mobile, and again in that item's detail. On an item eligible for `Sesuaikan saldo` the label SHALL be a button that opens that item's adjustment. A Per rekening group SHALL state how many of its pockets need it.

#### Scenario: Flagged pocket opens its reconciliation
- **GIVEN** the pocket "Kantong Utama" under "Bank Jago" has `reconciliation_required = true`
- **WHEN** the owner opens `/accounts` at mobile or desktop width
- **THEN** the pocket tile SHALL show "Perlu dicocokkan" with a warning icon
- **AND** under Per rekening the "Bank Jago" group SHALL show "1 kantong perlu dicocokkan"
- **AND** activating the label with a pointer or the keyboard SHALL open "Sesuaikan saldo" for Kantong Utama without opening the tile's detail

#### Scenario: Unflagged accounts show no label
- **WHEN** an account or pocket has `reconciliation_required = false`
- **THEN** no reconciliation label SHALL be shown for it

#### Scenario: Flag on an item that cannot be reconciled here
- **GIVEN** an amount-tracked investment product with `reconciliation_required = true`
- **WHEN** the owner opens `/accounts`
- **THEN** its tile and detail SHALL show "Perlu dicocokkan" as a label without an action

#### Scenario: Flag clears after reconciliation
- **WHEN** the owner completes `Sesuaikan saldo` for a flagged account
- **THEN** the refreshed accounts list SHALL no longer show the label for that account

#### Scenario: Over limit comes first
- **WHEN** a flagged credit account is also over its limit
- **THEN** the tile SHALL show "Melewati limit" as its one note, and the detail SHALL list both

### Requirement: Manual Balance Check
The web app SHALL offer "Cocokkan saldo" for every liquid account, pocket, and parent whose pockets are all liquid. It runs only when the owner asks, never on a schedule. It SHALL compare the typed balance with the recorded balance without changing the ledger. A parent SHALL be compared as its own rows plus its pockets' rows, each counted once.

#### Scenario: Exact match
- **GIVEN** a pocket recorded at Rp 1.250.000
- **WHEN** the owner checks it with Rp 1.250.000
- **THEN** the difference SHALL be Rp 0, no row SHALL be written, and "Saldo cocok" SHALL be offered

#### Scenario: Parent checked as a group
- **GIVEN** a parent with Rp 100.000 of its own and two pockets with Rp 400.000 and Rp 500.000
- **WHEN** the owner checks the parent with Rp 1.000.000
- **THEN** the recorded balance SHALL be Rp 1.000.000, and "Sesuaikan saldo" SHALL NOT be offered for the parent

#### Scenario: Not a liquid account
- **WHEN** the owner checks an investment product or a parent holding one
- **THEN** the check SHALL be refused with `balance_check_not_liquid`, and another owner's account SHALL answer 404

### Requirement: Balance Check Causes
The check SHALL list likely causes found deterministically, with no AI, in the window since the account's last matched point or adjustment, or the last 30 days without one:
- a possible double booking;
- an unpaired movement leg;
- a held, skipped or unrecorded report;
- a report still being processed.

Each cause SHALL link to its row or Tinjau item. When at most three causes sum exactly to the difference, the check SHALL name them as the explanation.

#### Scenario: Difference explained by a double booking
- **GIVEN** a pocket with a Rp 500.000 income from a Jago notification, and a Rp 500.000 GoPay income on another account two seconds apart
- **WHEN** the owner checks the pocket with a balance Rp 500.000 lower than recorded
- **THEN** the explanation SHALL be that income, as a possible double booking, linked to its row

#### Scenario: Difference explained by an unpaired leg
- **GIVEN** a Rp 75.000 row filed as Internal Movement without a partner
- **WHEN** the check's difference is −Rp 75.000
- **THEN** the explanation SHALL be that unpaired leg

#### Scenario: Unexplained difference
- **WHEN** no set of at most three causes sums to the difference
- **THEN** the check SHALL show the difference and the causes without an explanation line

### Requirement: Matched Balance Point
"Saldo cocok" SHALL record a matched point only when the typed balance equals the recorded balance at that moment, and SHALL otherwise be refused with `balance_mismatch` and the difference. The next check of that account SHALL start from its newest matched point. A recorded matched point SHALL clear the checked account's own reconciliation-required state in the same database transaction; the pockets of a checked parent SHALL keep theirs.

#### Scenario: Next check starts at the match
- **GIVEN** a matched point recorded on 3 November
- **WHEN** the owner checks the account again on 5 November
- **THEN** only rows and reports after the matched point SHALL be considered, and the basis SHALL read "Sejak saldo cocok"

#### Scenario: Matching a flagged pocket clears its warning
- **GIVEN** the pocket "Tabungan" shows "Perlu dicocokkan" with a recorded balance of Rp 82.515
- **WHEN** the owner types Rp 82.515 in "Cocokkan saldo" and chooses "Saldo cocok"
- **THEN** a matched point SHALL be recorded and the pocket's reconciliation-required state SHALL be cleared, so the tile no longer shows "Perlu dicocokkan"

#### Scenario: A refused match keeps the warning
- **WHEN** the typed balance differs from the recorded one
- **THEN** the match SHALL be refused with `balance_mismatch` and the reconciliation-required state SHALL be unchanged

#### Scenario: A matching total keeps a pocket's warning
- **GIVEN** a flagged pocket under an account with pockets
- **WHEN** the owner matches the account's total
- **THEN** the pocket SHALL keep "Perlu dicocokkan"

### Requirement: Balance Check With Adjustment
"Sesuaikan saldo" SHALL keep its request, response and adjustment row unchanged. When it is opened from the balance check and succeeds, the web app SHALL record a matched point at the adjusted balance.

#### Scenario: Adjusting from the check
- **WHEN** the owner checks a pocket, sees a difference of +Rp 20.000 and chooses "Sesuaikan saldo"
- **THEN** one "Penyesuaian Saldo" income of Rp 20.000 SHALL be recorded as before, followed by a matched point at the typed balance

### Requirement: Batch Pocket Balance Reconciliation
The application SHALL provide an atomic `POST /api/accounts/batch-reconcile` endpoint and a batch balance update dialog on Rekening & Kantong (also reachable via `/accounts?sesuaikan=semua`). Submitting up to 50 eligible accounts SHALL lock them in deterministic order, create `Penyesuaian Saldo` adjustments for non-zero differences, clear `reconciliation_required`, and optionally record matched balance points inside one transaction. Any invalid or unowned account SHALL roll back the batch.

#### Scenario: Updating multiple pockets atomically
- **GIVEN** two liquid pockets tracked at Rp 1.000.000 and Rp 500.000, the first flagged `reconciliation_required`
- **WHEN** the owner submits Rp 1.015.000 for the first pocket and Rp 500.000 for the second with shared note "Bunga bulanan" and `record_match = true`
- **THEN** the first pocket receives one income adjustment of Rp 15.000 under "Penyesuaian Saldo" with note "Bunga bulanan" and clears `reconciliation_required`
- **AND** the second pocket creates no adjustment transaction, and both pockets record matched balance points in the same transaction

#### Scenario: Rolling back the entire batch on an ineligible account
- **GIVEN** one eligible liquid pocket and one credit account (or parent account with active pockets, or another owner's account)
- **WHEN** both are submitted together to `POST /api/accounts/batch-reconcile`
- **THEN** the server rejects the request with the matching error code (`credit_account_not_allowed`, `account_has_pockets`, or `account_not_found`)
- **AND** zero adjustments, flag clears, or matched points are persisted for the eligible pocket

#### Scenario: Batch balance dialog previews live variance
- **WHEN** the owner opens "Sesuaikan banyak saldo" from Rekening & Kantong's "…" menu and enters actual balances for two pockets
- **THEN** each edited row displays its signed variance or matched state before saving, only edited rows are submitted, and closing or completing refreshes balances cleanly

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
