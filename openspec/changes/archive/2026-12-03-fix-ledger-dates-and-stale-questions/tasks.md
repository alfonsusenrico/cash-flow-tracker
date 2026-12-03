# Tasks: fix-ledger-dates-and-stale-questions

## 1. Clear orphaned purpose questions on deletion and migration

- [x] 1.1 Update `delete_transaction_rows` and `delete_movement_rows` in `backend/app/services/ledger_mutations.py` to clear `notification_events.active_question` when deleting a linked transaction or movement, and add idempotent migration `db/migrations/V60__clear_orphaned_purpose_questions.sql`. Evidence: PostgreSQL-backed tests in `backend/tests/test_stale_purpose_questions.py` verifying transaction deletion, movement deletion, and `V60` orphan cleanup.

Expected Result: deleted transactions never leave lingering `purpose` questions in `notification_events`.

## 2. Expose custom date range in LedgerFilterDialog

- [x] 2.1 Add `from` and `to` date inputs, period interplay (`all` on date pick, clear on `cycle`/`month` or reset), inline reversed-range validation, and Indonesian/English copy (`id.json`, `en.json`) to `frontend/src/components/transactions/LedgerFilterDialog.tsx`. Evidence: component and ledger page tests in `frontend/src/app/ledger/page.test.tsx` covering applying a date range, chip removal, reset, and reversed-range validation with zero axe violations.

Expected Result: owners can filter `Transaksi` by any custom start/end date window from the filter dialog.

## 3. Verify and deliver

- [x] 3.1 Run full backend tests against migrated disposable PostgreSQL (`V60`), full frontend checks (`type-check`, `lint`, `test`, `build`), `openspec validate --all --strict`, and production-build browser + axe check of `Filter transaksi` custom date range at 1440 and 390 px (light & dark); write `verification.md`.
- [x] 3.2 After owner acceptance: archive with `openspec archive -y fix-ledger-dates-and-stale-questions`, commit, push `fix/ledger-dates-and-stale-questions`, and report the pushed branch.

Expected Result: verified branch ready for owner review and PR merge.
