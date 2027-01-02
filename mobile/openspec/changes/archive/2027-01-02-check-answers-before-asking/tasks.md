# Tasks

## 1. One check
- [x] 1.1 Check all open items in one request and apply the results together, with the fallback for an older server. Evidence: unit tests with settled, open, missing, deleted and being-answered items, and the number of requests.
- [x] 1.2 Use it on opening and every hour, with the 3-second wait. Evidence: unit tests with a slow, failing and offline server.

Expected Result: web answers reach the phone together.

## 2. Reminder
- [x] 2.1 Check, then count. Evidence: worker tests for none left, some left, offline and timeout.

Expected Result: no reminder for settled questions.

## 3. Verification and delivery
- [x] 3.1 Unit tests, lint, build, and a check against the local backend: answer as the web does, then run the check and the reminder. No emulator is installed, so it runs the app's code on the computer. Evidence: `verification.md`.
- [x] 3.2 After the owner accepts: archive, push and open the pull request. The release tag waits for the owner's own instruction.

Expected Result: ready for companion 2.5.0.
