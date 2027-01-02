# Tasks

## 1. Rule
- [x] 1.1 Decide known, different amount, too soon and not enough history. Evidence: unit tests at 10%, just over 10%, 19 and 20 days, and for another account, another owner and the switch.
- [x] 1.2 Record a known salary in the notification step. Evidence: database test from notification to confirmed receipt and new cycle, including a repeated notification.

Expected Result: only the monthly salary is recorded without a question.

## 2. Explaining
- [x] 2.1 The reason in the question and the explanation on the recorded row. Evidence: API tests in both languages, and a payload test against the rules of companions 1.8.0 and 2.4.10.

Expected Result: the owner sees why it was automatic or why it was asked.

## 3. Verification and delivery
- [x] 3.1 If another change to "Purpose Question for Merchant-Less Notifications" merged first, copy its text into this change's block. Evidence: `openspec validate --all` and the diff.
- [x] 3.2 Full backend and web checks as CI runs them, and `verification.md`.
- [x] 3.3 After the owner accepts: archive, push and open the pull request.

Expected Result: one reviewed pull request and no phone release.
