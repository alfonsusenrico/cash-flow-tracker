# Proposal: fix-ledger-dates-and-stale-questions

Approved by owner on 2026-12-03.

## Why

Auditing real usage uncovered two concrete bugs in the backend and web ledger:
1. Deleting a transaction or movement leaves `notification_events.active_question` populated when `ON DELETE SET NULL` clears `transaction_id`, leaving orphaned `purpose` questions in the database indefinitely.
2. Custom date-range filtering (`from` / `to` -> `from_date` / `to_date`) is already wired in the backend, URL parser (`lib/ledgerFilters.ts`), and `Transaksi` toolbar chips, yet `LedgerFilterDialog` provides no date inputs to set a custom range from the UI.

## What Changes

- Clear `notification_events.active_question` inside `delete_transaction_rows` and `delete_movement_rows` whenever a linked transaction or movement is deleted, and add an idempotent Flyway migration (`V60__clear_orphaned_purpose_questions.sql`) to clear existing orphaned purpose questions.
- Add accessible `Dari tanggal` / `Sampai tanggal` (`From date` / `To date`) inputs with range validation to `LedgerFilterDialog`, wired directly into `FilterDraft` (`from` / `to`) and `Transaksi`'s existing URL/chip flow.

## Capabilities

- `notification-purpose-questions`
- `transaction-ledger-management`

## Impact

- `backend/app/services/ledger_mutations.py`
- `db/migrations/V60__clear_orphaned_purpose_questions.sql` (new)
- `backend/tests/test_stale_purpose_questions.py` (new)
- `frontend/src/components/transactions/LedgerFilterDialog.tsx`
- `frontend/src/messages/id.json`
- `frontend/src/messages/en.json`
- `frontend/src/app/ledger/page.test.tsx`
