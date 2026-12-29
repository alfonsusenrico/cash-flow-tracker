# Verification Record: `keep-deleted-notifications-deleted`

- **Date:** 2026-12-29
- **Branch:** `fix/companion-deleted-notifications`, from `origin/main` `f08eaa37`
- **Data:** synthetic only, with a local fake tracker.

## Defects reproduced first
`DeletedNotificationsTest` on the unchanged code: 11 of 14 tests failed, each at the expected assertion. A deleted row became `recorded` again when its reply arrived, and a deleted notification still in the drawer was captured as new after the clean-up. The 3 that passed describe behaviour that must stay. A refused saved answer also posted a notification for a deleted row. A test for the same case with a sender answer was added with the fix, so it was not run on the old code.

## Checks on the fix
- `DeletedNotificationsTest`: 15 passed.
- `testDebugUnitTest`, whole suite: 70 suites, 695 tests, 0 failures, 0 errors, 6 skipped.
- `lintDebug`: 0 errors.
- `assembleDebug`: passed on its own. In the combined run with three test processes its `mergeExtDexDebug` step ran out of Java heap space, a limit of this computer's build set-up and not of the code.
- `openspec validate --all --strict`: 11 passed, 0 failed. `git diff --check`: passed.

## Not run
- **Device tests (`androidTest`):** they do not compile on `main` either. `SourcePocketBackendIntegrationTest`, `SourcePocketQuestionUiTest` and `SourcePocketReplyPersistenceTest` still call older signatures, and CI does not compile them. No emulator is installed. `CompletionPersistenceTest` was updated for the new undo call but not run.
- **A real phone:** nothing was installed. Android reading the drawer again was simulated by capturing the same posting twice.
