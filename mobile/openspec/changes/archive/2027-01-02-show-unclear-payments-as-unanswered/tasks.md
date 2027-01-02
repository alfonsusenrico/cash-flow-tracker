# Tasks

## 1. Alert and list
- [x] 1.1 One "Perlu dijawab" alert with answer actions, reminder on and off. Evidence: unit tests that no second alert is posted, and for locked, answered, closed and invalid questions.
- [x] 1.2 "Perlu dicek" in the list and detail page. Evidence: `CompanionModelTest` and a result without a review status.

Expected Result: the phone never calls an unanswered payment done.

## 2. Verification and delivery
- [x] 2.1 Unit tests, lint, build and TalkBack labels. The emulator check was not run, because no emulator is installed; a check on a real phone stays open before the 2.5.0 release. Evidence: `verification.md`.
- [x] 2.2 After the owner accepts: archive, push and open the pull request. The release tag waits for the owner's own instruction.

Expected Result: ready for companion 2.5.0.
