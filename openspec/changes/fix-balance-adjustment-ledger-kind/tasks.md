# Tasks: fix-balance-adjustment-ledger-kind

## 1. Backend movement filter separation

- [x] 1.1 Update `TYPE_FILTER_SQL["movement"]` and `TYPE_FILTER_SQL["transfer"]` in `backend/app/routers/transactions.py` to stop treating `is_excluded_from_budget = true` rows as movements while preserving `t.type = 'transfer'`, `t.movement_id IS NOT NULL`, and `system_key = 'internal_movement'`. Evidence: PostgreSQL-backed tests in `backend/tests/test_balance_adjustment_ledger.py` proving a reconciled balance adjustment appears in unfiltered `GET /api/transactions`, is excluded from `type=movement`, `type=expense`, `type=income`, and `type_counts.movement`, while real paired and unpaired movements stay in `type=movement`.

Expected Result: balance adjustments no longer pollute the Pindah saldo tab or count.

## 2. Frontend adjustment row and dialog presentation

- [x] 2.1 Add `isBalanceAdjustmentCategory` to `frontend/src/lib/systemCategories.ts`, add `"adjustment"` to `RowKind` in `frontend/src/components/transactions/rows.tsx` (neutral signed amount, real category name, account meta, neutral `"Penyesuaian saldo"` / `"Balance adjustment"` status, `routeIncomplete === false`), and update `TransactionDialog.tsx` to render single-account facts (`Jenis: Penyesuaian saldo`) and open `TransactionEditDialog` on edit. Evidence: unit tests in `rows.test.tsx` and `ledger/page.test.tsx` covering positive and negative balance adjustments on desktop, mobile, detail dialog, and edit trigger.

Expected Result: balance adjustments display cleanly as adjustments without "Pindah saldo" or "Pasangan belum ditemukan".

## 3. Verify and deliver

- [x] 3.1 Run full backend tests against migrated disposable PostgreSQL (`TEST_DATABASE_URL`, `REQUIRE_TEST_DATABASE=1`), full frontend checks (`type-check`, `lint`, `test`, `build`), `openspec validate --all --strict`, and production-build browser + axe check of `/ledger` with a synthetic balance adjustment at 1440 and 390 px (light & dark); write `verification.md`.
- [ ] 3.2 After owner acceptance: archive with `openspec archive -y fix-balance-adjustment-ledger-kind`, commit, push `fix/balance-adjustment-ledger-kind`, open the PR (`gh pr create`), and report its URL.

Expected Result: verified PR ready for owner review and merge.
