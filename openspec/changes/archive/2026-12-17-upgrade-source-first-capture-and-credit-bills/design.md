# Design

## Context

See `proposal.md` for motivation. `ManualView.tsx` currently puts `Nominal (IDR)` above source account selection, defaults to the first liquid account regardless of balance, exposes static `+10k..+500k` chips in every mode, and delegates liquid balance checks solely to backend 409 responses. `MovementEditDialog.tsx` and `TransactionEditDialog.tsx` share the same server-only balance check. `BillsSection.tsx` renders each credit bill as a single whole-row button opening `AccountDetailDialog`, requiring an extra click to pay.

## Goals / Non-Goals

**Goals:**
- Make account selection precede amount entry in `ManualView` across `Pengeluaran`, `Pemasukan`, and `Perpindahan`.
- Share one pure balance-evaluation module across `ManualView`, `MovementEditDialog`, and `TransactionEditDialog` matching backend `resolve_effective_account`, `already_taken`, and `takes_more` rules.
- Keep `ManualView.tsx` modular by extracting pure helpers and focused subcomponents.
- Comply strictly with `copyRegister.test.ts` (zero literal UI copy in translated roots, neutral Indonesian and plain English), `hideBalances` masking, and WCAG 2.2 AA (zero nested buttons, 44 px phone targets, high contrast in both themes).

**Non-Goals:**
- No backend or database contract modifications.
- No blocking of credit purchases above `credit_limit`.
- No changes to `SentenceView` (`Tulis transaksi`).

## Decisions

### D1: Pure Balance Resolution Matching Backend Rules (`frontend/src/lib/accountBalance.ts`)
- **Decision:** Extract `resolveEffectiveAccount`, `liquidBalanceState`, and `creditLimitState` into `frontend/src/lib/accountBalance.ts`. Parent accounts with active child pockets resolve to `default_pocket_id`, else preferred main-pocket names (`atm`, `kantong utama`, `main pocket`, `utama`, `tabungan`, `checking`), else first active child pocket.
- **Edit-dialog parity:** `liquidBalanceState` accepts `alreadyTaken` (default `0`). `available = effectiveBalance + alreadyTaken`, `takesMore = amount > alreadyTaken`, and `overBalance = amount > 0 && takesMore && amount > available`. This mirrors `backend/app/routers/transactions.py` (`PATCH /transactions/{id}`) and `movements.py` (`PATCH /movements/{id}`) so rows on negative post-notification accounts can still be edited without raising the debit.
- **Rejected alternative:** Reading `account.balance` directly on parent rows or blocking any `amount > balance` on edits. Rejected because parent rows hold aggregated child totals (or `0` in nested fixtures) and existing debits already reduced the displayed balance.

### D2: Mode-Scoped Account Memory and Funded Defaults (`frontend/src/lib/captureDefaults.ts`)
- **Decision:** Persist `{ expense, income, movementSource, creditPaymentSource }` in `localStorage` under `cft:capture:lastAccount` inside `try/catch` guards. On save success, update only the matching mode key (liquid accounts only). Default selection prefers explicit caller defaults, then remembered active funded accounts, then the first funded liquid account (or for credit-bill payments, the first liquid account covering `billAmount`, else highest-balance funded liquid account), falling back to `liquidAccounts[0]`.
- **Rejected alternative:** Server-side user-preference columns. Rejected as unnecessary schema/API churn for a purely ergonomic per-device UI default.

### D3: Source-First Visual Order with Desktop Typing Focus Preserved
- **Decision:** Render account controls (`Kapan bayar` + `Bayar dari`, `Masuk ke`, or `Arah perpindahan`) before `Nominal (IDR)` in DOM and visual order. Keep `#capture-amount` as initial desktop focus when opening blank capture (so users can immediately type when the remembered source is already right, or `Shift+Tab` once to change source), and move initial desktop focus to `#capture-source` when opened from a prefilled bill (`initialTargetAccountId` + `initialAmount` without `initialSourceAccountId`). Keep `focusTitle={phone}` on viewports below 768 px.
- **Rejected alternative:** Always focusing the `<select>` on desktop. Rejected because 80%+ of entries use the remembered source and forcing an extra `Tab` slows rapid `N` entry.

### D4: Context- and Balance-Aware Quick Chips (`frontend/src/components/capture/AmountQuickChips.tsx`)
- **Decision:** Extract quick-chip rendering into `AmountQuickChips.tsx`:
  - Liquid `Pengeluaran`: `+10k..+500k` disabled when `(parsedAmount || 0) + inc > availableSpendable`, plus `Semua` setting `availableSpendable` (disabled when `availableSpendable <= 0` or already equal).
  - Credit `Pengeluaran` and `Pemasukan`: unconstrained `+10k..+500k` without `Semua`.
  - Liquid-source `Perpindahan`: `25%`, `50%`, and `Semua` (`Math.floor(availableSpendable * share)`).
  - Credit-target `Perpindahan`: bill chip row offering `Bayar bulan ini` (`next_due.left_to_pay`) and `Bayar semua utang` (`credit_owed`, when `credit_owed > 0` and either no next bill or `credit_owed > next_due.left_to_pay`). Bill chips remain clickable even if the current source lacks funds so the owner immediately sees the shortfall and can switch `Dari rekening`.
- **Rejected alternative:** Disabling bill chips when the current source is short. Rejected because owners often fill the bill amount first and then pick which funded pocket pays it.

### D5: Shared Inline Balance Feedback (`frontend/src/components/capture/BalanceStatusLine.tsx`)
- **Decision:** Render one concise `tabular-nums` status line under `Nominal (IDR)` using existing tokens (`.hint`, `.err`, `.c-warning`, `MaskedMoney`):
  - Liquid `overBalance`: `role="alert"` inline error showing available balance and shortfall; typed digits are never cleared or clamped; submit is disabled and Enter focuses the amount field.
  - Liquid `amount > 0 && !overBalance`: muted `Sisa setelahnya {amount}`.
  - Liquid `amount === 0`: muted `Saldo tersedia {amount}` (or warning `Saldo kosong` when `available <= 0`).
  - Credit edit over-limit (`TransactionEditDialog`): non-blocking `.c-warning` line (`Melewati limit {amount}`).
- **Rejected alternative:** Clamping the input value as the user types. Rejected because silently mutating digits hides typos and breaks switching accounts after typing.

### D6: Credit-Bill Payment Copy & Expense-to-Bill Switch
- **Decision:** When `type === "movement" && targetIsCredit`, label the submit button `Bayar tagihan` (`Pay bill`), pending `Membayar…`, saved `✓ Tagihan dibayar`, and use a bill-specific name placeholder (`Misalnya bayar tagihan {account}`). Inside `ManualView` `Detail tambahan` (when `!accountIsCredit` and active credit accounts with `credit_owed > 0` exist), render a compact `Bayar tagihan kredit` block with 1-tap buttons per owed credit account that switch to `Perpindahan` targeting that account with a funded source and prefilled bill amount.
- **Rejected alternative:** Adding a fourth top-level mode tab (`Bayar tagihan`). Rejected because 320 px mobile headers already tightly fit three modes (`Pengeluaran`, `Pemasukan`, `Perpindahan`), and credit-bill repayment is structurally a movement.

### D7: Non-Nested 1-Click `Bayar` on `Target & Tagihan` Bill Rows
- **Decision:** Preserve `creditAccountId` on `plan` rows in `bills.ts`. In `BillsSection.tsx`, when `onPayCredit` is provided for a `credit` bill row or a credit-linked `plan` row with `shown > 0`, wrap the `<ListRow>` button and a sibling `<button type="button" className="ws-btn ws-btn-sm tg-bill-pay">` inside a flex `<li>` (`.tg-bill-item`), keeping zero nested interactive elements and 44 px touch targets on phone viewports.
- **Rejected alternative:** Nesting a button inside `ListRow` or replacing row-click with pay-only. Rejected because nested interactive controls fail WCAG 2.2 AA and replacing row-click would remove direct access to account/plan details.

## Risks / Trade-offs

- **[Risk] Stale cached `/accounts` balance in React Query after background mobile ingestion** → Mitigation: Server still enforces authoritative `ensure_sufficient_funds`; `ManualView` already focuses the account/amount and preserves values if a 409 arrives.
- **[Risk] `localStorage` unavailable in restricted browser contexts or leaking between unit tests** → Mitigation: Wrap all storage reads/writes in `try/catch` and clear storage in test hooks.
- **[Risk] Copy-register regressions in English/Indonesian catalogues** → Mitigation: Keep all strings in `en.json`/`id.json` using neutral register without banned jargon/pronouns and verify with `copyRegister.test.ts`.
