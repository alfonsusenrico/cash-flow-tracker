# Tasks

## 1. Data and setting
- [x] 1.1 Migration for the column and two tables, with ownership and uniqueness rules. Evidence: migration test on disposable PostgreSQL from the current version.
- [x] 1.2 Read, save and validate the set-aside pocket. Evidence: `test_set_aside.py`, including another owner's account and every invalid kind.

Expected Result: a credit account remembers its pocket and behaves as before without one.

## 2. Matching and asking
- [x] 2.1 Match typed purchases: single, two or three, two possible matches, near amounts, edits and deletions. Evidence: unit tests and database tests, including two moves at once.
- [x] 2.2 Open, list, count and close the question; hide it from companions before 2.5.0. Evidence: API tests for the result, Tinjau, counts and each version.

Expected Result: only unexplained captured moves ask, once each.

## 3. Answering
- [x] 3.1 Suggestions, text through Catat's reader, partial amounts, "Bukan belanja", repeat and undo. Evidence: API tests with a fake model, including model failure and balances before and after.
- [x] 3.2 Confirm the capture prompts, model and settings are unchanged, so the live eval is not required; run its offline tests. Evidence: the diff and `verification.md`.

Expected Result: an answer records exactly one purchase, and undo restores the earlier state.

## 4. Web
- [x] 4.1 The setting in the account form, the question in Tinjau and the open questions, and the link on move and purchase windows. Evidence: component tests, and a browser check at 390 and 1280 px with keyboard, both languages and both themes.

Expected Result: the owner can answer everything from the web without a new phone version.

## 5. Verification and delivery
- [x] 5.1 Full backend and web checks as CI runs them, `openspec validate --all`, and `verification.md`.
- [ ] 5.2 After the owner accepts: archive, push and open the pull request.

Expected Result: one reviewed pull request; the phone part follows in `answer-set-aside-purchases`.
