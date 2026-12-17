# Design: Companion Parser Parity, Notification-Bar Actions, Lockscreen Privacy, and Bibit Capture

## Context
Batch 1B pairs with backend Batch 1A (`add-source-pocket-quick-options-bibit-and-capture-verbs`) and remains 100% backward-compatible if deployed before or after Batch 1A.

## Goals and Non-Goals
- **Goals:**
  - Eliminate decimal-cent 100× amount mismatches and single-pocket Jago verb misfires between mobile and backend.
  - Bring `MappingConfirmationNotifier` and `TransactionNotifier` up to the same lockscreen privacy floor as the other companion notifiers.
  - Allow 1-tap source-pocket confirmation directly from the notification bar using `quick_options` when supplied by the backend.
  - Capture real `com.bibit.bibitid` notifications while keeping Bibit promo/market alerts local (`KEEP_LOCAL`).
  - Eliminate the `UncaughtExceptionsBeforeTest` flake in `PurposeQuestionUiTest`.
- **Non-Goals:**
  - Do not alter Room database schema (no migration needed).
  - Do not allow answering source-pocket notifications while the device is locked.

## Decisions

### D1. Unified IDR amount parsing and parser parity in `NotificationProcessor.kt`
- Replace all `.replace(".", "").replace(",", "").toDoubleOrNull()` calls in `extractDetectionSummary` with `CaptureClassifier.parseIdrAmount(...)?.toDouble()` (and for Stockbit `lots`, strip grouping safely via `parseIdrAmount`).
- Add `MOVE_VERB_PATTERN = Regex("""\b(?:moved|memindahkan|dipindahkan)\b""", RegexOption.IGNORE_CASE)` and guard `jagoOutPocketRegex` and `jagoInPocketRegex` with `MOVE_VERB_PATTERN.containsMatchIn(text)` to match `notification_parser.py`.
- Add `jagoTransferOutRegex` (`You've transferred Rp... to ...`, Jago package only, `expense`/`out`), `bcaRdnRegex` (`RDN (earning|spending) of (IDR|Rp) ... at ... category`, BCA package only), and `stockbitDepositRegex` (`Dana kamu senilai Rp... sudah dapat digunakan`, Stockbit package only, `income`/`in`).
- Scope `gopayOutRegex` and `gopayInRegex` to GoPay/Gojek packages (`com.gojek.gopay`, `com.gojek.app`, `com.gopay.wallet`) and set `gopayInRegex` `labelNotes` and `categoryName` to `"Transfer Masuk"` instead of `"Internal Movement"`.
- **Rejected alternative:** Stripping trailing `,00`/`.00` ad hoc per regex. Rejected because `CaptureClassifier.parseIdrAmount` already mirrors backend `parse_idr_amount` for both Indonesian (`500.000,00`) and English (`500,000.00`) separators.

### D2. Lockscreen privacy on all companion notifications
- In `MappingConfirmationNotifier.kt`: set `.setVisibility(NotificationCompat.VISIBILITY_PRIVATE)` and `.setPublicVersion(...)` with generic title `"Konfirmasi rekening diperlukan"`, set `lockscreenVisibility = VISIBILITY_PRIVATE` on the channel, and guard `manager.getNotificationChannel(CHANNEL_ID)?.importance != NotificationManager.IMPORTANCE_NONE`.
- In `TransactionNotifier.kt`: set `.setVisibility(NotificationCompat.VISIBILITY_PRIVATE)` and `.setPublicVersion(...)` with generic title `"Transaksi baru tercatat"`, and set `lockscreenVisibility = VISIBILITY_PRIVATE` on channel creation.
- **Rejected alternative:** Leaving `TransactionNotifier` public because it is informational. Rejected because it contains exact Rupiah amounts and account names.

### D3. 1-tap notification-bar actions for `source_pocket` questions
- Extend `ConfirmationPrompt` (`ApiModels.kt`) with optional `@SerializedName("quick_options") val quickOptions: List<AccountRef>? = null`.
- Validate `quickOptions` in `SourcePocketQuestions.valid`: if present, filter to at most 2 valid entries (`validUuid(id)` and non-blank `label.length <= 150`, distinct IDs).
- In `SourcePocketConfirmationNotifier.post`:
  - When valid `quickOptions` are present, add up to 2 direct broadcast actions (label truncated with `PurposeQuestionNotifier.actionLabel(label)`), each backed by a new `SourcePocketAnswerReceiver` `PendingIntent` with `setAuthenticationRequired(true)` on API 31+, plus a 3rd action `"Pilih lain"` opening the app chooser.
  - When `quickOptions` is absent or empty (older server), keep the existing single `"Pilih sumber dana"` action opening the app.
- `SourcePocketAnswerReceiver` mirrors `PurposeAnswerReceiver` / `SenderReplyReceiver`: checks `KeyguardManager.isDeviceLocked` (refuses while locked and keeps prompt answerable), validates extras and pairing context, calls `SourcePocketReplies(context).enqueue(rowId, questionId, accountId)`, updates notification via `SourcePocketConfirmationNotifier.showState(...)`, and records an attempt in `AnswerAttemptRecorder`.
- **Rejected alternative:** Fetching `/source-pockets` inside the BroadcastReceiver. Rejected because broadcast receivers have strict time budgets and `quick_options` already arrives with the question.

### D4. Safe Bibit registration (`com.bibit.bibitid`)
- Add `TargetApp("com.bibit.bibitid", "Bibit", "Investasi reksa dana & auto-debit Bibit", "bibit", 0xFF00AB6B)` to `FinancialSourceRegistry.APPS_LIST`, add `<package android:name="com.bibit.bibitid" />` to `AndroidManifest.xml` `<queries>`, and add `BIBIT("Bibit", byApp = true)` to `ActivityFilter`.
- In `CaptureClassifier.classify`, extend unsettled-noise handling for Bibit (`packageName.equals("com.bibit.bibitid", ignoreCase = true)`) just like Stockbit so unsettled Bibit market/NAV alerts are `KEEP_LOCAL` (`MARKET_INFO` / `PROMOTIONAL` / `SETTLEMENT_UNPROVEN`), while settled Bibit notifications with an IDR amount are `SEND` (`MONEY_EVENT`) so the backend stores and routes them safely to `Tinjau`.
- **Rejected alternative:** Adding unverified Bibit auto-debit regexes now. Rejected because exact Bibit notification wording has not been captured yet.

### D5. Stabilize `PurposeQuestionUiTest` coroutine flake
- Inspect Robolectric/Compose coroutine cleanup in `PurposeQuestionUiTest` (and `TestApplication` / sibling Compose UI tests) to find what left an uncaught coroutine exception before `chipsAndTextAnswerAreReachableAtLargeText` ran, and isolate/clean up that test scope deterministically without weakening assertions.

## Failure Behaviour & Compatibility
- No Room DB version bump or migration required.
- If the backend has not yet deployed Batch 1A (`quick_options` absent), `SourcePocketConfirmationNotifier` falls back seamlessly to `"Pilih sumber dana"`.
- If the phone is locked when a quick-option action fires, `SourcePocketAnswerReceiver` refuses cleanly and keeps the notification answerable.
