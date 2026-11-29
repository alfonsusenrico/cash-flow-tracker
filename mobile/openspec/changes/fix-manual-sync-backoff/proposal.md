# Proposal: fix-manual-sync-backoff

## Why
When the server or internet is unreachable for an extended period, `NotificationSyncWorker` and `TextCaptureWorker` return `Result.retry()`, placing their unique WorkManager slots (`IMMEDIATE_SYNC_WORK` and `TEXT_CAPTURE_WORK`) into exponential backoff (up to 5 hours). Once connectivity returns, tapping **"Kirim sekarang"** (or **"Coba lagi"**, **"Kirim ke Tracker"**, **"Kirim ulang"**) calls `SyncScheduler.enqueueImmediateSync()` and `SyncScheduler.enqueueTextCaptures()` with `ExistingWorkPolicy.KEEP` without triggering in-process submission (`DirectSync`). WorkManager silently ignores the new request and keeps the sleeping backoff timer, so zero `POST /api/ingest/notifications` or queued typed-capture requests are sent while the UI shows pending items stuck on the phone.

## Expected Outcome
Tapping **"Kirim sekarang"** (or any owner-initiated send action) immediately submits pending notifications and queued typed captures in-process and replaces any sleeping WorkManager backoff timer, so pending transactions reach the server right away after an outage without toggling Auto-Sync off and on.

## What Changes
- Add a `replace: Boolean = false` parameter to `SyncScheduler.enqueueImmediateSync()` and `SyncScheduler.enqueueTextCaptures()` that uses `ExistingWorkPolicy.REPLACE` when `true` and keeps `ExistingWorkPolicy.KEEP` for automatic background fallbacks.
- Update `SyncScheduler.enqueueCompletion()` so manual refresh (`refresh = true`, `!continuation`) uses `ExistingWorkPolicy.REPLACE` instead of `KEEP`.
- Update `CompanionViewModel.syncNow()` to trigger in-process submission (`DirectSync.trigger()` and `TextCaptures.sendQueued()` on `Dispatchers.IO`) in addition to replacing any sleeping WorkManager jobs (`enqueueImmediateSync(replace = true)` and `enqueueTextCaptures(replace = true)`).
- Update sibling owner-initiated notification send actions in `CompanionViewModel` (`resendIgnored`, `sendLocal`, `saveAndSyncUnsynced`) and `AutoSync.setEnabled(true)` to trigger `DirectSync.trigger()` and pass `replace = true`.
- Add focused unit tests proving owner-triggered sends replace a backed-off unique work entry and invoke direct submission, while automatic retries keep `ExistingWorkPolicy.KEEP`.

## Non-goals
- Changing WorkManager's default exponential backoff curve for automatic background retries while offline.
- Changing backend ingestion endpoints, database schema, or web frontend code.
- Bumping or tagging a signed companion release (the owner tags `android-vX.Y.Z` on `main` separately after merge).

## Capabilities
- Modified: `notification-capture` (no new project capability added).

## Impact
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SyncScheduler.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/AutoSync.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/ui/shell/CompanionViewModel.kt`
- `mobile/app/src/test/java/com/alfonsusenrico/financialtracker/listener/AutoSyncTest.kt` (and/or a new focused `ManualSyncPreemptionTest.kt`)
