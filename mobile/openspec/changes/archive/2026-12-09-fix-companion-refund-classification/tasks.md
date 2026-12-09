# Tasks: Fix Companion Refund Classification and Cross-App Payment Regex Scoping

## Phase 1: On-Device Refund Parsing and Capture Classification
- [x] 1.1 Update `NotificationProcessor.kt` to parse settled Indonesian and English refund notifications as `income` (`expectedDirection = "in"`, clean merchant counterparty, package-appropriate `sourceAccount`, `categoryName = "Refund"`) ahead of outgoing payment regexes, scope `gopayPayRegex` to GoPay packages, and guard Jago/GoPay payment regexes against refund wording.
  - Evidence: Unit tests in `mobile/app/src/test/java/com/alfonsusenrico/financialtracker/listener/RefundClassificationTest.kt` verify ShopeePay/Jago/English refunds and existing GoPay payment regression.
- [x] 1.2 Update `CaptureClassifier.kt` to add settled refund recognition taking precedence over `OUT_PATTERN`, while keeping pending/failed/unsettled refund notifications `KEEP_LOCAL` (never `SEND` as expense or settled income).
  - Evidence: Unit tests in `RefundClassificationTest.kt` verify `SEND` on settled refunds and `KEEP_LOCAL` (`HARD_NOISE` / `UNRECOGNISED`) on pending, requested, or failed refund wording.
- Expected Result: On-device summary and capture classifier match backend refund classification and eliminate cross-app GoPay regex misfires.

## Phase 2: Full Verification, Review, and Delivery
- [x] 2.1 Run `./gradlew --no-daemon testDebugUnitTest`, `./gradlew --no-daemon lintDebug`, `./gradlew --no-daemon assembleDebug`, `openspec validate --all --strict`, and `git diff --check` in `mobile/`.
  - Evidence: Recorded in `mobile/openspec/changes/fix-companion-refund-classification/verification.md` with exact revision, test counts, lint/build outcomes, and synthetic data scope.
- [x] 2.2 Perform change review, present verification proof for owner acceptance, archive the OpenSpec change, and push branch `fix/companion-refund-classification` (never approving or merging).
  - Evidence: Clean `git status`, archived change under `mobile/openspec/changes/archive/`, pushed branch reported to owner.
- Expected Result: Verified, archived mobile bug-fix branch ready for owner review and merge (and subsequent release tag/APK install if requested).
