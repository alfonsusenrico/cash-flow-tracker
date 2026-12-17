# Proposal

Approved as Batch 2 of the owner's 3-batch roadmap on 2026-12-11 (resumed 2026-12-17).

## Why

In `Catat transaksi`, asking for the amount before choosing the source account leads to blind defaults (such as a low-balance `Cash` account) and avoidable server-side insufficient-funds rejections after typing a large transfer or expense. Paying a credit bill also takes too many steps: `Perpindahan` into a credit account only offers the next due bill (not paying all owed bills at once), keeps generic spending placeholders, has no shortcut from `Pengeluaran` when looking under debt/bill fields, and `Target & Tagihan` bill rows require opening a detail dialog before starting payment.

## What Changes

- Reorder `Catat transaksi` (`ManualView`) so account selection (`Bayar dari`, `Masuk ke`, or `Arah perpindahan`) appears above `Nominal (IDR)` across all three modes, while preserving keyboard accessibility and phone bottom-sheet focus behavior.
- Add smart source-account defaults that remember the last-used account per mode (including credit-bill funding source) in browser storage and skip `Rp 0` liquid accounts when a funded liquid account exists.
- Add live inline balance validation (`Saldo tersedia`, `Sisa setelahnya`, and inline over-balance error disabling submission without erasing typed digits) for liquid `Pengeluaran` and liquid `Perpindahan`, resolving parent accounts through their effective default pocket. Credit `Pengeluaran` keeps non-blocking over-limit warnings.
- Make quick-amount chips balance- and context-aware: disable over-balance `+10k..+500k` chips and add `Semua` for liquid `Pengeluaran`; offer `25%`, `50%`, and `Semua` for liquid-source `Perpindahan`; offer both `Bayar bulan ini` and `Bayar semua utang` (when total owed exceeds the next due bill) for credit-bill targets.
- Use clearer credit-bill payment copy (`Bayar tagihan` action and bill-oriented name placeholder), add a 1-tap switch from `Pengeluaran` (`Detail tambahan`) to pay an owed credit account, and add a 1-click `Bayar` action on credit-bill rows in `Target & Tagihan`.
- Mirror live inline balance validation (respecting `already_taken` and `takes_more` rules) in `MovementEditDialog` and `TransactionEditDialog`.

## Expected Outcome

The owner can record daily expenses, silent pocket moves, and credit-bill payments (single month or full owed balance) from `Catat transaksi` or `Target & Tagihan` with immediate source-balance visibility, zero accidental over-balance submissions, and fewer clicks.

## Non-Goals

- No backend API changes or database schema migrations.
- No blocking of over-limit credit purchases (they remain allowed with a warning).
- No automatic recording of credit-bill payments from push notifications (e-wallet bill-paid notices carry no amount).
- No production deployment; verification runs locally against unit tests, build checks, and headless Chromium accessibility checks.

## Capabilities

### New Capabilities

- None. Existing project capabilities (`database`, `deployed`, `money`, `personal-data`, `background-jobs`, `api-consumers`, `multi-user`, `llm`) remain unchanged.

### Modified Capabilities

- `accessible-financial-input-forms`: Source-first form ordering, smart defaults skipping zero-balance liquid accounts, balance-aware quick chips, and live inline liquid-balance validation across capture and edit dialogs.
- `credit-accounts`: Dual bill-payment chips (`Bayar bulan ini` and `Bayar semua utang`), `Bayar tagihan` movement copy for credit targets, 1-tap switch from `Pengeluaran` details to credit-bill payment, and 1-click `Bayar` action on `Target & Tagihan` credit-bill rows.

## Impact

- Frontend components: `ManualView.tsx`, `CaptureDialog.tsx`, `MovementEditDialog.tsx`, `TransactionEditDialog.tsx`, `BillsSection.tsx`, `GoalsView.tsx`, `bills.ts`, plus new focused modules `accountBalance.ts`, `captureDefaults.ts`, `AmountQuickChips.tsx`, `BalanceStatusLine.tsx`.
- Translations & styles: `frontend/src/messages/{en,id}.json`, `frontend/src/app/globals.css`.
- Tests: unit tests for new helpers and updated/expanded tests in `ManualView.test.tsx`, `MovementEditDialog.test.tsx`, `TransactionEditDialog.test.tsx`, `goals/page.test.tsx`, `copyRegister.test.ts`, plus headless Chromium + `axe-core` audit across light/dark themes and desktop/phone widths.
