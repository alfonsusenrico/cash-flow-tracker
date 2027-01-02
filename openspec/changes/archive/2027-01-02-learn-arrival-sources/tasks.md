# Tasks

## 1. Learning
- [x] 1.1 Read earlier choices per key, with corrections and sides reported by their own app. Evidence: `test_arrival_learning.py` with agreeing, mixed, corrected, archived and another owner's moves.
- [x] 1.2 A read-only replay that prints only counts of silent, asked and waiting arrivals, run on synthetic data. Running it on the owner's records needs their separate yes. Evidence: replay output.

Expected Result: every kind of arrival has one clear outcome before anything is recorded differently.

## 2. Completing and asking
- [x] 2.1 Complete strong matches through the existing function. Evidence: tests for balance, an existing row, several rows, a late report, two events at once and the switch; totals stay equal.
- [x] 2.2 The question, its answers, "Bukan dari akun saya" and undo. Evidence: API tests, and a payload test against the rules of companions 1.8.0 and 2.4.10.

Expected Result: an arrival is completed, asked about once, or left as today.

## 3. Web
- [x] 3.1 The basis on the move, suggestions in Tinjau, and "Uang masuk" in Kebiasaan. Evidence: component tests and a browser check at 390 and 1280 px in both languages and themes.

Expected Result: the owner sees what was automatic and why.

## 4. Verification and delivery
- [x] 4.1 Full backend and web checks as CI runs them, `openspec validate --all`, and `verification.md`. The emulator check with the released companion was not run, because no emulator is installed; its payload was checked with tests and over HTTP.
- [x] 4.2 After the owner accepts: archive, push and open the pull request.

Expected Result: one reviewed pull request and no phone release.
