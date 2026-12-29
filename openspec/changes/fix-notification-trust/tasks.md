# Tasks: Trustworthy Notification Outcomes and Visible Held Notifications

## Phase 1: Wording rules
- [ ] 1.1 Add regression tests for the reported texts and their negative paths, and see them fail for the expected reason.
  - Evidence: `backend/tests/test_notification_trust.py` fails before the fix.
- [ ] 1.2 Add `notification_wording.py` and use it in the parser and the fact collector (D1–D7).
  - Evidence: the new tests, the noise, refund, model-reading and corpus suites pass.
- Expected Result: no proven settlement is discarded, no failure settles, no code is stored.

## Phase 2: Logging
- [ ] 2.1 Check every application log call for personal content.
  - Evidence: the audit is recorded in `verification.md`.
- [ ] 2.2 Configure logging at startup and name the exception type in the worker's catch-all (D8, D9).
  - Evidence: `backend/tests/test_application_logging.py`, including a real uvicorn process.
- Expected Result: each application line appears once with its level and no content.

## Phase 3: Held notifications on the server
- [ ] 3.1 Add the dismiss endpoint (D11).
  - Evidence: database tests for the held states, repeat, late answer, recorded, foreign and resubmitted events.
- [ ] 3.2 Return held notifications in the queue and count them in the summary (D10, D12, D13).
  - Evidence: database tests for reasons, actions, retrying, exhausted retries, second observations and another owner.
- Expected Result: the queue and the badge agree about what needs the owner.

## Phase 4: Tinjau
- [ ] 4.1 Add the two folders, the item, its dialogs and both catalogues (D10–D12, D14).
  - Evidence: component tests for every action, keys, hidden balances, refusal, phone sheet, axe in both languages, and the copy register.
- Expected Result: every held notification can be answered or dismissed from the web.

## Phase 5: Verification
- [ ] 5.1 Run the full backend suite on migrated PostgreSQL 16, the frontend type check, lint, tests and build, `openspec validate --all --strict` and `git diff --check`.
  - Evidence: counts in `verification.md`.
- Expected Result: the branch is ready for the owner's review. The change stays active until acceptance.
