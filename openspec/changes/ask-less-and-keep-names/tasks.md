# Tasks

## 1. Rule and names
- [x] 1.1 Near amounts first, then any amount with the limit. Evidence: `test_habit_learning.py`, simulation.
- [x] 1.2 Settled or neutral name and merchant. Evidence: `test_habit_learning.py`.
- [x] 1.3 Typed answers saved word for word. Evidence: `test_ingestion_memory_and_purpose.py`, `test_self_redaction_roundtrip.py`.
- [x] 1.4 Each past name offered once. Evidence: `test_ingestion_memory_and_purpose.py`.

Expected Result: repeated payments are recorded without a question and no name is invented.

## 2. Visible list
- [x] 2.1 `GET /api/habits` and Pengaturan > Kebiasaan show name and limit. Evidence: `test_habit_list.py`, `HabitsSettings.test.tsx`.
- [x] 2.2 User guide updated.

Expected Result: the owner can see what each habit records and up to which amount.

## 3. Verification
- [x] 3.1 Backend suite, frontend tests, type-check, lint, build, OpenSpec, browser check. Evidence: `verification.md`.
- [ ] 3.2 After the owner accepts the result, archive this change, push the branch and open the pull request.
