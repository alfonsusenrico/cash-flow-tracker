# Proposal: Companion Parser Parity, Notification-Bar Actions, Lockscreen Privacy, and Bibit Capture

- **Change Name:** `fix-companion-parser-notifications-and-bibit`
- **Status:** Approved by owner on `2026-12-11`
- **Branch:** `fix/companion-parser-and-notifications` (from `origin/main` `8ea087ee`)

## Why
Our 2026-12-11 phone and codebase audit uncovered four mobile defects and two daily-usage friction gaps:
1. **Decimal-cent 100× bug:** `NotificationProcessor.kt` strips `.` and `,` raw on Jago, GoPay, ShopeePay, and Stockbit patterns instead of calling `CaptureClassifier.parseIdrAmount`, turning `Rp500.000,00` into `50000000` and triggering `conflicting_mobile_amount` in `Tinjau`.
2. **Parser parity gaps:** `NotificationProcessor.kt` omits the backend's `MOVE_VERB_PATTERN` guard on single-pocket Jago moves, lacks `JAGO_TRANSFER_OUT_PATTERN`, `BCA_RDN_PATTERN`, and `STOCKBIT_DEPOSIT_PATTERN`, and labels all GoPay inbound transfers as `"Internal Movement"` without package scoping.
3. **Lockscreen privacy gap:** `MappingConfirmationNotifier` and `TransactionNotifier` expose exact Rupiah amounts and account labels on the lockscreen, unlike `PurposeQuestionNotifier`, `SourcePocketConfirmationNotifier`, and `SenderConfirmationNotifier`.
4. **Notification-bar friction:** `SourcePocketConfirmationNotifier` only offers `"Pilih sumber dana"` (opening the app), even though the owner answers prompts almost exclusively from the notification bar.
5. **Unmonitored Bibit auto-topups:** `com.bibit.bibitid` is not registered in `FinancialSourceRegistry`, so monthly `RDN BCA -> Bibit` top-up notifications are dropped before capture.
6. **CI flake:** `PurposeQuestionUiTest > chipsAndTextAnswerAreReachableAtLargeText` intermittently fails in GitHub Actions with `UncaughtExceptionsBeforeTest`.

## Expected Outcome
- Cent-formatted amounts parse identically to the backend, non-move Jago pocket notices no longer misreport `internal`, and Jago transfer-out, BCA RDN, Stockbit deposit, and GoPay inbound previews match backend parsing.
- All companion notifications enforce `VISIBILITY_PRIVATE` with generic lockscreen text.
- Unnamed Jago source-pocket notifications offer up to 2 direct 1-tap pocket action buttons from `quick_options` plus `"Pilih lain"` directly in the notification shade.
- `com.bibit.bibitid` is registered as an enabled monitored app so settled monthly Bibit auto-topups reach the server for safe review while Bibit promo/market alerts stay local.
- `PurposeQuestionUiTest` runs deterministically without coroutine leakage.

## What Changes
- **`NotificationProcessor.kt`, `CaptureClassifier.kt`:** Route all amount parses through `CaptureClassifier.parseIdrAmount`, enforce `MOVE_VERB_PATTERN`, add Jago transfer-out / BCA RDN / Stockbit deposit patterns, package-scope and relabel GoPay inbound, and align Bibit unsettled-noise handling (`KEEP_LOCAL`).
- **`FinancialSourceRegistry.kt`, `ActivityFilter.kt`, `AndroidManifest.xml`:** Register `com.bibit.bibitid` (`Bibit`) in the registry, manifest `<queries>`, and Aktivitas filter bar.
- **`MappingConfirmationNotifier.kt`, `TransactionNotifier.kt`:** Enforce `VISIBILITY_PRIVATE`, generic `publicVersion`, and channel-importance check.
- **`ApiModels.kt`, `SourcePocketQuestions.kt`, `SourcePocketConfirmationNotifier.kt`, `SourcePocketAnswerReceiver.kt`, `AndroidManifest.xml`:** Support up to 2 direct 1-tap `quick_options` actions plus `"Pilih lain"`, reusing `SourcePocketReplies` with `setAuthenticationRequired(true)` and locked-device refusal.
- **`PurposeQuestionUiTest.kt`:** Stabilize coroutine cleanup in Robolectric Compose test setup.

## Non-Goals
- No `OVO` (`ovo.id`) registration.
- No speculative Bibit deterministic auto-booking regexes before real Bibit wording is observed.
- No backend code changes (covered in Batch 1A).
- Signed release APK tagging (`android-v2.4.9`) and phone installation occur only after owner acceptance and merge.
