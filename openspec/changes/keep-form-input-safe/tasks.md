# Tasks

## 1. Amounts
- [x] 1.1 Read typed and pasted amounts. Evidence: `amountText.test.ts` for both regions.
- [x] 1.2 Add `AmountInput` and use it for every rupiah field. Evidence: `AmountInput.test.tsx`, and no other input formats its own amount.

Expected Result: no amount is changed by a factor without the owner seeing it.

## 2. Closing and saving
- [x] 2.1 Ask before closing a changed form, and ignore drags out of a dialog. Evidence: `ShellDialog.test.tsx`.
- [x] 2.2 Fail at once without a connection, and announce a late save. Evidence: `ManualView.test.tsx`, `api.test.ts`.

Expected Result: nothing typed is lost by accident, and no save is silent.

## 3. Forms
- [x] 3.1 Two views in the debt payment dialog. Evidence: `DebtPaymentDialog.test.tsx`.
- [x] 3.2 Name next to the amount, default pocket balances, plan form on a phone, errors on fields. Evidence: component tests.

Expected Result: every form in the audit list behaves as specified.

## 4. Verification and delivery
- [x] 4.1 Run the web checks and the audit script again. Evidence: `verification.md`.
- [ ] 4.2 After the owner accepts: archive, push and open the merge request.
