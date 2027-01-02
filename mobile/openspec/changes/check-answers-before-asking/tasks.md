# Tasks

## 1. One check
- [ ] 1.1 Check all open items in one request and apply the results together, with the fallback for an older server. Evidence: unit tests with settled, open, missing, deleted and being-answered items, and the number of requests.
- [ ] 1.2 Use it on opening and every hour, with the 3-second wait. Evidence: unit tests with a slow, failing and offline server.

Expected Result: web answers reach the phone together.

## 2. Reminder
- [ ] 2.1 Check, then count. Evidence: worker tests for none left, some left, offline and timeout.

Expected Result: no reminder for settled questions.

## 3. Verification and delivery
- [ ] 3.1 Unit tests, lint, build, and an emulator check: answer on the local web, then open the app and run the reminder. Evidence: `verification.md`.
- [ ] 3.2 After the owner accepts: archive, push and open the pull request. The release tag waits for the owner's own instruction.

Expected Result: ready for companion 2.5.0.
