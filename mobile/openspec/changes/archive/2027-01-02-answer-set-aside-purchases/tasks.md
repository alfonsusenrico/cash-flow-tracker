# Tasks

## 1. Question
- [x] 1.1 Validate, store and re-check the new type. Evidence: unit tests for valid, invalid, closed and older-server results.
- [x] 1.2 The Tanya card, evening count and stored replies. Evidence: unit and Compose tests, including offline, partial and repeated answers.

Expected Result: the question is answered on the phone with one tap or a few words.

## 2. Verification and delivery
- [x] 2.1 Unit tests, lint, build and TalkBack labels. The emulator check was not run, because no emulator is installed; a check on a real phone stays open before the 2.5.0 release. Evidence: `verification.md`.
- [x] 2.2 After the owner accepts: archive, push and open the pull request. The release tag waits for the owner's own instruction.

Expected Result: 2.5.0 is ready to release.
