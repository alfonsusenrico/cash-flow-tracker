# Tasks

## 1. Regression tests first
- [x] 1.1 Reproduce both defects with failing tests. Evidence: the tests in 2.1 and 3.1 fail on `f08eaa37` for the expected reason.

Expected Result: both causes are proven by a test, not only by reading the code.

## 2. Deleted rows ignore replies
- [x] 2.1 `consume` and `updateCheckFailure` leave a deleted row unchanged and post nothing. Evidence: unit tests for deletion during a send, during a check, during a failed check, and before a saved answer is delivered (the answer is accepted once and not repeated).
- [x] 2.2 "Urungkan" refreshes a sent row, sends an unsent one and only restores a kept one. Evidence: unit tests for all three, and the existing undo tests.

Expected Result: a deleted row returns only through "Urungkan", with the tracker's result.

## 3. Longer memory without content
- [x] 3.1 Erase the content after 3 days, remove the row after 90, and leave deleted rows out of the other cleanups. Evidence: database tests at 3, 8 and 90 days, with more than 1000 rows, and with an answer still waiting.
- [x] 3.2 A new capture of an erased row is refused, by posting identity and by `payload_hash`, and a sibling app's copy is still recognised. Evidence: `CaptureStore` tests.

Expected Result: a deleted notification that is still in the drawer is not captured or sent again.

## 4. Verification and delivery
- [x] 4.1 `./gradlew --no-daemon testDebugUnitTest lintDebug assembleDebug`, `openspec validate --all --strict` in `mobile/`, `git diff --check`. Evidence: `verification.md`.
- [x] 4.2 Run the device tests on an emulator, or record them as not run. Evidence: `verification.md`.
- [ ] 4.3 After the owner accepts the result, archive this change, push the branch and open the pull request. The owner merges, releases and installs the new version.
