# Proposal: fix-balance-adjustment-ledger-kind

**Approval:** Approved by owner on 2026-11-30 (`"ok"`).

## Why
Balance adjustments (`Penyesuaian Saldo`, `system_key = "balance_adjustment"`) are created with `is_excluded_from_budget = true` so they do not pollute spending or income totals. However, both `frontend/src/components/transactions/rows.tsx` (`rowKind()`) and `backend/app/routers/transactions.py` (`TYPE_FILTER_SQL["movement"]`) treat any row with `is_excluded_from_budget = true` as a `"movement"` (`Pindah saldo`). Because a balance adjustment has no partner account or second leg, the ledger flags it with the yellow warning `"Pasangan belum ditemukan"`, labels it `"Pindah saldo"`, shows movement `Dari / Ke / Status pasangan` fields in the detail dialog, counts it under the `Pindah saldo` tab, and disables editing (since `movement_id` is null).

## Expected Outcome
Balance adjustments (`Penyesuaian Saldo` and other non-movement budget-excluded rows) appear under **Semua** (and their account's list) as balance adjustments—never as `"Pindah saldo"`, never showing `"Pasangan belum ditemukan"`, never counted under `Pindah saldo` / `Pengeluaran` / `Masuk`, and opening cleanly in the detail and edit dialogs.

## What Changes
- **Backend (`backend/app/routers/transactions.py`):** Remove `OR c.is_excluded_from_budget = true` from `TYPE_FILTER_SQL["movement"]` and `TYPE_FILTER_SQL["transfer"]`, matching real movements via `t.type = 'transfer' OR t.movement_id IS NOT NULL OR system_key = 'internal_movement'` (excluding investments and top-up legs). Balance adjustments remain excluded from `expense`, `income`, and `movement` tabs while appearing under unfiltered `Semua`.
- **Frontend (`systemCategories.ts`, `rows.tsx`, `TransactionDialog.tsx`):**
  - Add `isBalanceAdjustmentCategory()` helper in `systemCategories.ts`.
  - Add `"adjustment"` to `RowKind` for `isBalanceAdjustmentCategory(category_system_key) || is_excluded_from_budget` (when not a top-up or movement).
  - Render `"adjustment"` rows with their real category name (`Penyesuaian Saldo`), account meta (never `"Pasangan belum ditemukan"`), neutral `"Penyesuaian saldo"` / `"Balance adjustment"` status, signed neutral amount (`+Rp …` / `−Rp …`), non-movement detail facts (`Jenis: Penyesuaian saldo`), and working `"Ubah"` editing via `TransactionEditDialog`.
- **Tests:** Add focused backend and frontend regression tests covering `balance_adjustment` list filtering, `type_counts`, row rendering (`rowKind`, `routeIncomplete`, `rowMeta`, `rowStatus`, `rowCategory`, `RowAmount`), and detail dialog facts.

## Non-goals
- Changing how `POST /accounts/{id}/reconcile` creates balance adjustments or how reports exclude `is_excluded_from_budget` rows from spending/income.
- Adding a separate dedicated "Penyesuaian" tab to the ledger rail.

## Capabilities
- Modified: `transaction-ledger-management` (no new project capability added).

## Impact
- `backend/app/routers/transactions.py`
- `frontend/src/lib/systemCategories.ts`
- `frontend/src/components/transactions/rows.tsx`
- `frontend/src/components/transactions/TransactionDialog.tsx`
- `backend/tests/test_balance_adjustment_ledger.py` (new)
- `frontend/src/components/transactions/rows.test.tsx`
- `frontend/src/app/ledger/page.test.tsx`
