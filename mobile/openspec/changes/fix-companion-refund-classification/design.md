# Design: Fix Companion Refund Classification and Cross-App Payment Regex Scoping

## Context
The Android companion runs two deterministic stages before sending a notification to `/api/ingest/notifications`:
1. `NotificationProcessor.extractDetectionSummary` produces a structured `DetectionSummary` (`expectedAmount`, `expectedDirection`, `expectedCounterparty`, `eventClass`, `sourceAccount`, `categoryName`).
2. `CaptureClassifier.classify` decides `SEND` / `KEEP_LOCAL` / `DROP` using `summary` plus fallback `OUT_PATTERN`, `IN_PATTERN`, and `SETTLED_PATTERN`.

Because `gopayPayRegex` ran without a package guard or refund guard, a ShopeePay refund quoting `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."` matched as a GoPay expense (`expectedDirection = "out"`).

## Goals and Non-Goals
- **Goals:**
  - Keep Android on-device classification aligned with backend refund rules so `expectedDirection = "in"` matches backend `direction = "income"`.
  - Prevent cross-app regex collisions (`gopayPayRegex` firing on ShopeePay).
  - Keep pending/failed/requested refund notices out of `SEND` / recognised income.
- **Non-Goals:**
  - Modifying Room tables, UI screens, or notification channels.
  - Matching non-financial promotional refund/cashback offers.

## Decisions

### D1. Check settled refund patterns before outgoing payment regexes in `NotificationProcessor`
- **Decision:** Add settled refund recognition ahead of Jago/GoPay outgoing payment regexes in `NotificationProcessor.extractDetectionSummary` (mirroring backend `notification_parser.py`). Extract:
  - `eventClass = "income"`
  - `expectedDirection = "in"`
  - `expectedAmount` from the refund or refunded-payment Rupiah amount
  - clean `expectedCounterparty` (merchant name stripped of trailing `telah dikembalikan`, `berhasil`, `has been refunded`, punctuation)
  - `sourceAccount` mapped from `packageName` (`ShopeePay`, `GoPay`, `Bank Jago`, `BCA`, or generic fallback)
  - `categoryName = "Refund"` / `labelNotes = "Refund"`
  Guard against `HARD_NOISE` failure/in-progress terms (`gagal`, `failed`, `pending`, `tertunda`, `sedang diproses`, `diajukan`, `ditolak`) so failed/pending refund messages never match.
- **Rejected alternative:** Fixing only `gopayPayRegex` without adding refund parsing. Rejected because `CaptureClassifier.kt`'s `OUT_PATTERN` still matches `Pembayaran` and would still classify the refund as `"out"`.

### D2. Scope `gopayPayRegex` to GoPay packages and guard payment regexes against refund wording
- **Decision:** Require `packageName.contains("gojek", ignoreCase = true) || packageName.contains("gopay", ignoreCase = true)` before running `gopayPayRegex`, and skip both `jagoPay*Regex` and `gopayPayRegex` whenever refund wording (`pengembalian dana`, `dikembalikan`, `refund`) is present in the notification text.
- **Rejected alternative:** Leaving `gopayPayRegex` unscoped across all packages. Rejected because ShopeePay and Bank Jago share Indonesian phrasing (`Pembayaran sebesar Rp... ke ...`) that caused both wrong direction and wrong `sourceAccount = "GoPay"`.

### D3. Mirror refund precedence in `CaptureClassifier.kt`
- **Decision:** Add `REFUND_SETTLED_PATTERN` and `REFUND_CONTEXT_PATTERN` to `CaptureClassifier.kt`, aligned with backend `notification_evidence.py`:
  - Settled refund phrasing (`pengembalian dana ... berhasil`, `telah dikembalikan`, `berhasil dikembalikan`, `has been refunded`, `refund ... successful`) counts as settled and resolves fallback direction to `"in"` even when `OUT_PATTERN` also matches embedded `Pembayaran` / `Payment` / `paid`.
  - Unsettled or failed refund phrasing (`sedang diproses`, `gagal`, `pending`, `failed`) never resolves to `"out"` or settled `"in"` and stays `KEEP_LOCAL` (`HARD_NOISE` or `UNRECOGNISED`).
- **Rejected alternative:** Dropping all refund notifications on the phone. Rejected because completed refunds change real account balances and must be sent to the tracker.

## Data, API, and Failure Behaviour
- **API payload:** Same `/api/ingest/notifications` schema; settled refunds now transmit `expected_direction = "in"`, `event_class = "income"`, clean `expected_counterparty`, and `source_account` matching the app package.
- **Room DB:** No migration; existing rows untouched.
- **Failure modes:** Unsettled/failed refund alerts stay local (`KEEP_LOCAL`), preventing false income or expense posts.
