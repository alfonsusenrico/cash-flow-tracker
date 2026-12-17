## ADDED Requirements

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
