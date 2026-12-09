# Verification Record: `fix-companion-refund-classification`

- **Date:** `2026-12-09`
- **Branch / Base Revision:** `fix/companion-refund-classification` from `origin/main` (`51ae88cd`)
- **Environment:** macOS local JDK 17 (`/opt/homebrew/opt/openjdk@17`), Android SDK (`compileSdk 35`, `targetSdk 35`), Robolectric 4.14.1, synthetic fixtures only.

## Checks Executed
1. **Unit tests (`./gradlew --no-daemon testDebugUnitTest` + `junit_summary.py`):**
   - **Result:** PASS — `67 suites, 671 tests, 0 failures, 0 errors, 6 skipped` (including 7 new unit tests in `RefundClassificationTest.kt` covering ShopeePay/Shopee main app settled refunds quoting payment wording, English Jago refund, fallback settled refund, pending/failed/submitted-request refund rejection, ordinary GoPay payment preservation, and cross-app GoPay regex isolation).
   - *Note:* The 6 skipped tests are pre-existing environment-skipped local-backend integration tests (`CaptureLocalBackendTest`).
2. **Android Lint (`./gradlew --no-daemon lintDebug`):**
   - **Result:** PASS — `BUILD SUCCESSFUL` (0 lint errors).
3. **Debug APK build (`./gradlew --no-daemon assembleDebug`):**
   - **Result:** PASS — `BUILD SUCCESSFUL`.
4. **OpenSpec & diff hygiene:**
   - `openspec validate --all --strict` (in `mobile/`): PASS.
   - `git diff --check`: PASS (0 whitespace or conflict issues).

## Not Run and Why
- Physical device instrumented tests (`connectedDebugAndroidTest`) and signed release APK (`assembleRelease`): release signing runs in GitHub Actions `android-release.yml` on `android-v*` tags after merge.
