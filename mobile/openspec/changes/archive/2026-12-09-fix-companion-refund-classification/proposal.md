# Proposal: Fix Companion Refund Classification and Cross-App Payment Regex Scoping

> Approved by owner: `2026-12-09`

## Why
When ShopeePay posts a settled refund notification quoting the original payment (for example, `"Pengembalian dana sebesar Rp42.500 berhasil"` with `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."`), the companion app's `NotificationProcessor.kt` matches it against an unscoped GoPay payment regex (`gopayPayRegex`) and sends `expected_direction = "out"` with a mangled counterparty (`"Cloud Services telah dikembalikan"`). Even without that regex, `CaptureClassifier.kt`'s `OUT_PATTERN` matches `Pembayaran` while `IN_PATTERN` has no refund terms, misclassifying settled refunds as outbound expenses on the phone.

## Expected Outcome
- Settled Indonesian and English refund notifications on supported financial apps (ShopeePay, GoPay, Bank Jago, BCA) are recognised on the device as `income` (`expectedDirection = "in"`), with clean merchant extraction (`"Cloud Services"` without trailing status words) and `categoryName = "Refund"`, and forwarded with `SEND` outcome.
- Pending, requested, or failed refund notices (`sedang diproses`, `diajukan`, `gagal`, `pending`, `failed`) are never classified as recognised income or expense transactions.
- GoPay payment regexes only execute for GoPay packages and never collide with ShopeePay or refund notifications.

## What Changes
- **`mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/NotificationProcessor.kt`:**
  - Add settled refund parsing before outgoing payment patterns (`jagoPay*`, `gopayPayRegex`), returning `eventClass = "income"`, `expectedDirection = "in"`, clean `expectedCounterparty`, institution-matched `sourceAccount`, and `categoryName = "Refund"`.
  - Guard Jago and GoPay payment regexes against refund wording, and restrict `gopayPayRegex` to GoPay packages (`gojek` / `gopay`).
- **`mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/CaptureClassifier.kt`:**
  - Mirror backend refund settlement/direction precedence so settled refund phrasing overrides embedded payment words (`Pembayaran`, `Payment`, `paid`), while pending/failed refund notices remain kept locally as `HARD_NOISE` or unrecognised.
- **Tests:** Add focused JVM unit tests under `mobile/app/src/test/` verifying ShopeePay, GoPay, Jago, and English refunds, GoPay non-refund payment preservation, and pending/failed refund rejection.

## Non-goals
- No Room database schema changes or UI layout changes.
- No changes to the backend ingestion pipeline in this change (handled in paired backend OpenSpec change `fix-refund-parsing-and-self-redaction`).
- No signed APK release tag or phone installation until merged and explicitly requested by the owner.

## Capabilities

### New Capabilities
*(None)*

### Modified Capabilities
- `notification-capture`: Settled refund notifications take precedence over embedded payment wording, extract clean merchant and `expectedDirection = "in"`, and scope GoPay payment regexes to GoPay packages.

## Impact
- **Mobile files:** `NotificationProcessor.kt`, `CaptureClassifier.kt`.
- **Tests:** New and updated unit tests in `mobile/app/src/test/java/com/alfonsusenrico/financialtracker/listener/`.
- **Backward compatibility:** Works safely with both current and updated backend builds; paired with the backend fix, both sides agree on `income` and auto-record cleanly without triggering `conflicting_mobile_direction`.
