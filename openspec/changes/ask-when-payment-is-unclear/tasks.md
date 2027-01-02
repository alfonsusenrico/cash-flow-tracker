# Tasks

## 1. Names
- [ ] 1.1 Neutral name and no merchant for payments without a shop, with the guess as a suggestion. Evidence: a test that fails today with a borrowed name and a borrowed merchant, for expense and income.

Expected Result: no entry carries a name its notification or the owner did not give.

## 2. Questions
- [ ] 2.1 A question for each flagged payment, including named shops. Evidence: one test per reason, confident payments without a question, and a payload test against the rules of companions 1.8.0 and 2.4.10.
- [ ] 2.2 Answers keep the shop's name and teach it. Evidence: answer, undo and next-payment tests.

Expected Result: the phone's open questions and Tinjau list the same payments.

## 3. Verification and delivery
- [ ] 3.1 If another change to "Purpose Question for Merchant-Less Notifications" merged first, copy its text into this change's block. Evidence: `openspec validate --all` and the diff.
- [ ] 3.2 Full backend and web checks as CI runs them, and `verification.md`.
- [ ] 3.3 After the owner accepts: archive, push and open the pull request.

Expected Result: one reviewed pull request that works with the installed phone version.
