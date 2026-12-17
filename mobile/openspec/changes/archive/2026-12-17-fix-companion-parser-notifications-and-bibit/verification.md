# Verification Record: `fix-companion-parser-notifications-and-bibit`

- **Date:** `2026-12-11`
- **Branch / Base Revision:** `fix/companion-parser-and-notifications` from `origin/main` (`8ea087ee`)
- **Environment:** macOS local JDK 17 (`/opt/homebrew/opt/openjdk@17`), Android SDK (`compileSdk 35`, `targetSdk 35`), Robolectric 4.14.1, synthetic fixtures only.

## Checks Executed
1. **Unit tests (`./gradlew --no-daemon testDebugUnitTest` + `junit_summary.py`):**
   - **Result:** PASS — `69 suites, 680 tests, 0 failures, 0 errors, 6 skipped` (including 9 new tests in `CompanionParserParityAndBibitTest.kt` and `Batch1NotificationPrivacyAndQuickActionsTest.kt` covering cent-formatted amounts, `MOVE_VERB_PATTERN`, Jago transfer-out, BCA RDN, Stockbit deposit, GoPay inbound package scoping and label, Bibit registration/filtering, lockscreen `VISIBILITY_PRIVATE` + generic `publicVersion` on `TransactionNotifier` and `MappingConfirmationNotifier`, 1-tap `SourcePocketAnswerReceiver` quick actions, locked-device refusal, and malformed intent tracing).
   - *Note:* The 6 skipped tests are pre-existing environment-skipped local-backend integration tests (`CaptureLocalBackendTest`).
2. **Root-cause fix for `PurposeQuestionUiTest` coroutine flake:**
   - **Diagnosis:** Fire-and-forget `Dispatchers.IO` coroutines in `SenderReplyDelivery.trigger` and `DirectSync.trigger` had no exception guard or test teardown cancellation, letting background IO exceptions after Robolectric teardown leak into `kotlinx.coroutines.test`'s global uncaught exception handler and trip `UncaughtExceptionsBeforeTest` in `PurposeQuestionUiTest`.
   - **Correction:** Guarded `SenderReplyDelivery.trigger` and `DirectSync.trigger` against non-cancellation exceptions, added `cancelActive()` on both, and cleared background coroutines + tables in `AnswerPathHarness.close()`.
3. **Android Lint (`./gradlew --no-daemon lintDebug`):**
   - **Result:** PASS — `BUILD SUCCESSFUL` (0 lint errors).
4. **Debug APK build (`./gradlew --no-daemon assembleDebug`):**
   - **Result:** PASS — `BUILD SUCCESSFUL`.
5. **OpenSpec & diff hygiene:**
   - `openspec validate --all --strict` (in `mobile/`): PASS (`11 passed, 0 failed`).
   - `git diff --check`: PASS.

## Not Run and Why
- Physical device instrumented tests (`connectedDebugAndroidTest`) and signed release APK (`assembleRelease`): release signing runs in GitHub Actions `android-release.yml` on `android-v2.4.9` after merge.
