# Design: fix-ledger-dates-and-stale-questions

## Technical Strategy

### 1. Clear orphaned purpose questions on transaction/movement deletion
- In `backend/app/services/ledger_mutations.py`:
  - `delete_transaction_rows(cur, user_id, transaction_id)`: before `DELETE FROM transactions`, clear `active_question = NULL, updated_at = NOW()` on `notification_events` for `user_id` where `active_question ->> 'type' = 'purpose'` and `(transaction_id = %s OR active_question ->> 'transaction_id' = %s)`.
  - `delete_movement_rows(cur, user_id, movement_id)`: capture all deleted transaction IDs (both legs and any linked fee row) and clear `active_question = NULL, updated_at = NOW()` on `notification_events` for `user_id` where `active_question ->> 'type' = 'purpose'` and `(movement_id = %s OR transaction_id = ANY(%s) OR active_question ->> 'transaction_id' = ANY(%s))`.
- Add idempotent Flyway migration `db/migrations/V60__clear_orphaned_purpose_questions.sql` to clear existing rows where `active_question ->> 'type' = 'purpose'` and `transaction_id IS NULL` (or no matching row exists in `transactions`).
- Rollback note: no schema change is introduced; cleared rows referenced deleted transactions that cannot be answered.

### 2. Custom date-range inputs in `LedgerFilterDialog`
- Extend `FilterDraft` in `frontend/src/components/transactions/LedgerFilterDialog.tsx` to include `from` and `to` (`Pick<LedgerFilters, ... | "from" | "to">`).
- Add a clean two-column date field pair (`Dari tanggal` / `Sampai tanggal` in `id.json`, `From date` / `To date` in `en.json`) inside `LedgerFilterDialog`:
  - Existing ISO instants `filters.from` / `filters.to` hydrate the inputs using `jakartaDay(value)` (`YYYY-MM-DD`).
  - Changing either date input converts `YYYY-MM-DD` to `${day}T00:00:00+07:00` (start) or `${day}T23:59:59+07:00` (end), and sets `draft.period = "all"` so `ledgerFilterQuery` and `ledgerApiParams` emit `from`/`to` (`from_date`/`to_date`).
  - Switching `draft.period` to `"cycle"` or `"month"` clears `draft.from` and `draft.to` so period and custom range never conflict.
  - Clicking `"Atur ulang"` clears `from` and `to` back to `null`.
  - If both dates are set and `fromDay > toDay`, block submit with an accessible inline error (`role="alert"`, `aria-invalid="true"`, `aria-describedby`).
- `frontend/src/app/ledger/page.tsx` already spreads `draft` into `updateFilters`, displays the removable date-range chip via `hasDateRange(filters)` + `rangeText(filters.from, filters.to)`, and updates `LedgerHero` and `CreditHeader` for custom windows.

## Guardrails

- No CSV export or receipt UI changes (explicitly out of scope per owner instruction).
- Preserve all existing URL query shapes (`from`, `to`, `period`, `offset`) and `parseLedgerFilters` behavior.
- Comply with `copyRegister.test.ts` and WCAG 2.2 AA form labeling/contrast/reflow.
