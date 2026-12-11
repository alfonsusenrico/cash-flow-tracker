# Tasks: Companion Parser Parity, Notification-Bar Actions, Lockscreen Privacy, and Bibit Capture

## Phase 1: Parser Parity & Bibit Capture
- [x] 1.1 Update `NotificationProcessor.kt` to parse all IDR amounts via `CaptureClassifier.parseIdrAmount`, guard single-pocket Jago regexes with `MOVE_VERB_PATTERN`, add `jagoTransferOutRegex`, `bcaRdnRegex`, and `stockbitDepositRegex`, and scope GoPay patterns to GoPay/Gojek packages with `"Transfer Masuk"` for inbound GoPay.
  - Evidence: Unit tests in `NotificationProcessorTest.kt` / `CompanionParserParityTest.kt` covering cent-formatted amounts, non-move Jago pocket phrasing, Jago transfer-out, BCA RDN, Stockbit deposit, and GoPay inbound label/package scoping.
- [x] 1.2 Register `com.bibit.bibitid` (`Bibit`) in `FinancialSourceRegistry.kt`, `ActivityFilter.kt`, and `AndroidManifest.xml` `<queries>`, and ensure `CaptureClassifier.kt` keeps unsettled/promo Bibit notices `KEEP_LOCAL` while marking settled amount notices `SEND`.
  - Evidence: `InstalledPackagesTest` passes manifest `<queries>` check; unit tests verify settled Bibit `SEND` vs promo/unsettled Bibit `KEEP_LOCAL`.
- Expected Result: Mobile parser matches backend rules without cent multiplication bugs and safely captures settled Bibit alerts.

## Phase 2: Lockscreen Privacy & 1-Tap Notification-Bar Source-Pocket Actions
- [x] 2.1 Enforce `VISIBILITY_PRIVATE`, generic `publicVersion`, and channel-importance check in `MappingConfirmationNotifier.kt` and `TransactionNotifier.kt`.
  - Evidence: Robolectric tests asserting `visibility == VISIBILITY_PRIVATE` and no amount/account leak in `publicVersion` for both notifiers.
- [x] 2.2 Add `quickOptions` to `ApiModels.kt` / `SourcePocketQuestions.kt`, add `SourcePocketAnswerReceiver.kt` (registered in `AndroidManifest.xml`), and update `SourcePocketConfirmationNotifier.kt` to render up to 2 direct 1-tap pocket actions (`setAuthenticationRequired(true)`) plus `"Pilih lain"` (with backward-compatible fallback when `quick_options` is absent).
  - Evidence: Robolectric tests in `SourcePocketAnswerPathTest.kt` verifying 1-tap enqueueing, locked-device refusal, malformed/stale intent rejection, and legacy server fallback.
- Expected Result: All companion alerts protect lockscreen privacy and unnamed Jago transfers can be answered directly from the notification bar.

## Phase 3: Test Flake Fix, Full Verification, and Delivery
- [x] 3.1 Diagnose and stabilize the `PurposeQuestionUiTest > chipsAndTextAnswerAreReachableAtLargeText` `UncaughtExceptionsBeforeTest` flake without weakening assertions.
  - Evidence: Root cause documented in `verification.md`; repeated `./gradlew --no-daemon testDebugUnitTest --tests "*.PurposeQuestionUiTest"` passes consistently.
- [x] 3.2 Run full `./gradlew --no-daemon testDebugUnitTest`, `./gradlew --no-daemon lintDebug`, `./gradlew --no-daemon assembleDebug`, `openspec validate --all --strict` (in `mobile/`), and `git diff --check`, recording results in `verification.md`.
  - Evidence: `mobile/openspec/changes/fix-companion-parser-notifications-and-bibit/verification.md`.
- [ ] 3.3 Perform change review, present verification proof for owner acceptance, archive the OpenSpec change, and push branch `fix/companion-parser-and-notifications` (never approving or merging).
  - Evidence: Clean `git status`, archived change under `mobile/openspec/changes/archive/`, pushed branch reported to owner.
- Expected Result: Verified, archived Batch 1B mobile branch ready for owner review, merge, and signed `android-v2.4.9` release.
