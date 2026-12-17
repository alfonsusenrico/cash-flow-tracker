# Tasks

## 1. Backend Batch Reconciliation & Bulk Transaction Actions
- [x] 1.1 Implement `backend/app/services/batch_reconcile.py` and `POST /api/accounts/batch-reconcile` in `backend/app/routers/accounts.py` with sorted locking, eligibility checks, atomic adjustments/flag clears/matched points, and rollback on failure. Verification: `pytest tests/test_batch3_reconcile_and_bulk.py` passes against PostgreSQL 16.
- [x] 1.2 Implement `backend/app/services/transaction_bulk.py` and `POST /api/transactions/bulk` in `backend/app/routers/transactions.py` (`set_category`, `add_tags`, `remove_tags`, `mark_reviewed`) with advisory + row locking, movement-leg rejection, 10-tag limit rollback, and undo tokens. Verification: `pytest tests/test_batch3_reconcile_and_bulk.py` passes against PostgreSQL 16.
- [x] 1.3 Write DB-backed regression tests in `backend/tests/test_batch3_reconcile_and_bulk.py` covering happy paths, atomicity rollbacks, cross-owner 404s, movement-leg rejections, tag limit enforcement, and 4-catalogue parity. Verification: full `pytest tests/ -q` passes (`2513 passed, 0 failed, 0 skipped`).

## 2. Translations & Design Tokens
- [x] 2.1 Add bilingual copy in `frontend/src/messages/en.json` and `frontend/src/messages/id.json` (`accounts.batchAdjust`, `accounts.tileMenu`, `transactions.bulk`, `commandPalette`, updated `shell` keys) strictly compliant with `copyRegister.test.ts` (zero banned words). Verification: `src/copyRegister.test.ts` (`13/13`) passes and key parity matches (`3028/3028`).
- [x] 2.2 Add Scandinavian minimalist styling for tile quick menu, batch reconcile rows, bulk action bar, and command palette in `frontend/src/app/globals.css` with 44 px phone touch targets and light/dark contrast. Verification: verified in headless Brave Chromium + `axe-core` audit (`32/32` cells).

## 3. Frontend Features (#4, #7, #5, #6)
- [x] 3.1 Implement `BatchReconcileDialog.tsx` and wire it into `AccountsView.tsx` ("…" menu + `/accounts?sesuaikan=semua` deep link). Verification: unit + `vitest-axe` tests pass in `src/app/accounts/page.test.tsx`.
- [x] 3.2 Add non-nested sibling "…" quick menu to `Tile.tsx`, `RekeningGroups.tsx`, and `AccountsView.tsx` (hidden in `Atur urutan`, wired to `BalanceCheckDialog`, `ReconciliationDialog`, `openMovementCapture`, and `/ledger?account=...`). Verification: `src/app/accounts/page.test.tsx` (`21/21`) passes with `0` axe violations.
- [x] 3.3 Implement `BulkActionBar.tsx`, `BulkActionDialogs.tsx`, toolbar `Pilih` entry, and dual bulk/merge selection in `frontend/src/app/ledger/page.tsx` and `LedgerToolbar.tsx`. Verification: `src/app/ledger/page.test.tsx` (`56/56`) passes with `0` axe violations.
- [x] 3.4 Implement `CommandPalette.tsx` and integrate it into `AppLayout.tsx`, `WorkspaceContext`, `TopBar.tsx`, `PhoneNav.tsx`, and `shortcuts.tsx`. Verification: `workspace.test.tsx` (`84/84`), `shortcuts.test.tsx` (`13/13`), and `CommandPalette.test.tsx` (`4/4`) pass with `0` axe violations.

## 4. Verification & Delivery
- [x] 4.1 Run `npm run type-check`, `npm run lint`, full `npm test`, `npm run build`, and `openspec validate --all --strict`. Verification: all exit 0 with zero errors, warnings, or skipped tests.
- [x] 4.2 Run headless Brave Chromium + `axe-core` WCAG 2.2 AA audit across light/dark × 1440/390/320 px + 200% zoom covering BatchReconcileDialog, tile "…" menu, Transaksi bulk bar, and Command Palette. Verification: `32/32` cells passed, `0` console/page errors, `0` axe violations, `0` horizontal overflow, `44 px` phone targets.
- [x] 4.3 Record verification evidence in `verification.md`, review final diff against `change-review/references/checklist.md`, commit cleanly on `feat/reconcile-bulk-and-command-palette`, and update `PROJECT_STATE.md`. Verification: `git diff --check` clean, `git status` clean.
