# Design: fix-balance-adjustment-ledger-kind

## Context
Balance adjustments created by `POST /accounts/{id}/reconcile` use the system category `balance_adjustment` (`Penyesuaian Saldo` / `Balance adjustment`) with `is_excluded_from_budget = true`, `kakeibo_type = null`, `type = 'income' | 'expense'`, and `movement_id = null`. Earlier ledger code used `is_excluded_from_budget = true` as a shortcut to detect legacy `Internal Movement` rows, which inadvertently swept `balance_adjustment` into `Pindah saldo` in both `backend/app/routers/transactions.py` (`TYPE_FILTER_SQL`) and `frontend/src/components/transactions/rows.tsx` (`rowKind`).

## Goals and Non-goals
- **Goal:** Separate real internal movements from balance adjustments / budget-excluded non-movement rows across ledger API filters and web UI row/dialog rendering.
- **Goal:** Keep balance adjustments excluded from spending, income, and movement totals/tabs while keeping them visible, readable, and editable under `Semua`.
- **Non-goal:** Modifying report totals (`report_figures.py`, `spending_basis.py`) or reconcile mutation logic.

## Decisions

### D1. Narrow `TYPE_FILTER_SQL["movement"]` and `["transfer"]` to real movements
- In `backend/app/routers/transactions.py`:
  - `TYPE_FILTER_SQL["movement"]` matches `(t.type = 'transfer' OR t.movement_id IS NOT NULL OR system_key = 'internal_movement') AND NOT system_key = 'investment' AND NOT TOPUP_LEG_SQL`.
  - `TYPE_FILTER_SQL["transfer"]` matches `(t.type = 'transfer' OR t.movement_id IS NOT NULL OR non_reportable_sql('c'))`.
- `expense` and `income` filters keep `COALESCE(c.is_excluded_from_budget, false) = false`, so balance adjustments remain excluded from both.
- **Rejected alternative:** Adding a new `adjustment` tab on the ledger rail. Rejected as unnecessary visual noise for occasional reconciliation entries; `Semua` and the account detail view already surface them clearly.

### D2. Add `"adjustment"` to `RowKind` in `rows.tsx`
- Check real movements first (`is_consolidated_transfer || movement_id || isMovementCategory(category_system_key)`).
- Then check `isBalanceAdjustmentCategory(category_system_key) || row.is_excluded_from_budget` → `"adjustment"`.
- Render `"adjustment"` with:
  - Category column: `row.category_name` (`Penyesuaian Saldo`).
  - Status column: existing localized key `transactions.detail.sources.reconcile` (`Penyesuaian saldo` / `Balance adjustment`) with a neutral dot.
  - Meta / phone line: account label (`Jago · Main Pocket`) / category name, never `Pasangan belum ditemukan`.
  - Amount: signed (`+` for income, `−` for expense) in neutral `.t-amt` ink.
  - Detail dialog: single-account `Facts` with `Jenis: Penyesuaian saldo`, no Kakeibo row, no `Dari / Ke / Status pasangan`, and `TransactionEditDialog` enabled when clicking `Ubah`.
- **Rejected alternative:** Treating balance adjustments as plain `"income"` / `"expense"` rows. Rejected because green `+Rp` / red `−Rp` with `"Uang masuk"` / `"Tanpa pilar"` status would visually imply they count as reportable income or spending.

## Risks and Rollback
- **Risk:** An older custom excluded category that was used as a manual transfer before `system_key` existed would render as `"adjustment"` rather than `"movement"` unless it has `movement_id` or `system_key = "internal_movement"`. Flyway migration already backfilled `system_key = "internal_movement"` on `"Internal Movement"`, so all genuine transfers retain `"movement"`.
- **Rollback:** Revert the commit; no schema migration is involved.
