# Tasks: Source-First Catat Transaksi & Credit-Bill Payment UX

## 1. Shared Balance & Default-Source Helpers
- [x] 1.1 Create `frontend/src/lib/accountBalance.ts` (effective default-pocket resolution, `liquidBalanceState` with `alreadyTaken`/`takesMore` parity, `creditLimitState`) and `frontend/src/lib/captureDefaults.ts` (safe per-mode `localStorage` account memory and funded default pickers skipping `Rp 0`), with focused unit tests in `frontend/src/lib/accountBalance.test.ts` covering standalone, parent-default-pocket, zero/negative balance, edit `alreadyTaken`, credit over-limit, and remembered-source fallbacks.
- Expected Result: Deterministic, backend-aligned balance math and default-source pickers verified in isolation.

## 2. Translations, Styles, and Shared Capture Primitives
- [x] 2.1 Add neutral Indonesian and plain English keys in `frontend/src/messages/id.json` and `frontend/src/messages/en.json` for balance availability/remaining/shortfall lines, `Semua` / `25%` / `50%` chips, `Bayar bulan ini` / `Bayar semua utang`, credit-bill movement action/placeholder, expense-to-credit-bill switch, and 1-click `Bayar` on bill rows; add token-based CSS rules in `frontend/src/app/globals.css` (disabled chip state, bill-row sibling button layout, 44 px phone target); verify `copyRegister.test.ts` passes with zero offenders.
- [x] 2.2 Create `frontend/src/components/capture/BalanceStatusLine.tsx` and `frontend/src/components/capture/AmountQuickChips.tsx` honoring `hideBalances` masking, `tabular-nums`, semantic `role="alert"` on over-balance, and accessible group/button states.
- Expected Result: Reusable, copy-register-compliant UI primitives and tokens ready for capture and edit forms.

## 3. Source-First Catat Transaksi & Credit-Bill Flow
- [x] 3.1 Refactor `frontend/src/components/capture/ManualView.tsx` and `frontend/src/components/capture/CaptureDialog.tsx` to place account selection (`Bayar dari`, `Masuk ke`, `Arah perpindahan`) above `Nominal (IDR)`, wire smart funded/remembered defaults, integrate `BalanceStatusLine` and `AmountQuickChips` (liquid cap + `Semua`, transfer `25%`/`50%`/`Semua`, credit `Bayar bulan ini` + `Bayar semua utang`), update credit-target submit/placeholder copy, and add the 1-tap credit-bill switch inside `Detail tambahan`. Update and expand `frontend/src/components/capture/ManualView.test.tsx` (including `vitest-axe` checks and negative/over-balance/parent-pocket/credit-warning paths).
- Expected Result: `Catat transaksi` opens source-first with live balance visibility, context-aware chips, and seamless credit-bill repayment from `N`.

## 4. Target & Tagihan 1-Click Bill Pay and Edit Dialog Parity
- [x] 4.1 Preserve `creditAccountId` on credit-bill plan rows in `frontend/src/components/goals/bills.ts`, add sibling 1-click `Bayar` buttons on credit-bill rows in `frontend/src/components/goals/BillsSection.tsx` wired through `GoalsView.tsx` to `WorkspaceContext.openMovementCapture`, and add tests in `frontend/src/app/goals/page.test.tsx` verifying 1-click launch, row-detail click preservation, and zero `axe` violations.
- [x] 4.2 Integrate `liquidBalanceState` and `BalanceStatusLine` (with `alreadyTaken`/`takesMore` parity and non-blocking credit limit warning) into `frontend/src/components/transactions/MovementEditDialog.tsx` and `frontend/src/components/transactions/TransactionEditDialog.tsx`, with unit and `vitest-axe` tests in `MovementEditDialog.test.tsx` and `TransactionEditDialog.test.tsx` covering unchanged existing debits, increased over-balance refusal, and valid edits.
- Expected Result: Consistent balance guardrails across create and edit flows plus 1-click bill payment from `Target & Tagihan`.

## 5. Full Verification, Browser Accessibility Audit, and Review
- [x] 5.1 Run `npm run type-check`, `npm run lint`, full `npm test` (Vitest), `npm run build`, `openspec validate --all --strict`, and `git diff --check`; run a headless Chromium (`--use-mock-keychain`) + `axe-core` WCAG 2.2 AA audit covering Catat transaksi (Pengeluaran, Perpindahan, credit-bill payment, over-balance state), edit dialogs, and Target & Tagihan across light and dark themes at desktop (1440 px) and phone (390 px and 320 px) widths plus 200% text resize; record all evidence in `verification.md`.
- Expected Result: Every automated check, build, spec validation, and browser/a11y check passes and is documented in `verification.md`.

## Workflow follow-up
- Present verification proof for owner acceptance, archive `upgrade-source-first-capture-and-credit-bills`, re-run `openspec validate --all --strict`, and push branch `feat/source-first-capture-and-credit-bills` (never approving or merging).
