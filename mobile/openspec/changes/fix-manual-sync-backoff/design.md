# Design: fix-manual-sync-backoff

## Context
During a multi-hour server/network outage, `NotificationSyncWorker` (`IMMEDIATE_SYNC_WORK`) and `TextCaptureWorker` (`TEXT_CAPTURE_WORK`) return `Result.retry()`. WorkManager schedules retries using exponential backoff (`30s` doubling up to `5h`). When connectivity returns and the owner taps **"Kirim sekarang"**, `CompanionViewModel.syncNow()` calls `SyncScheduler.enqueueImmediateSync()` and `SyncScheduler.enqueueTextCaptures()`, both of which pass `ExistingWorkPolicy.KEEP` and do not invoke `DirectSync.trigger()`. WorkManager drops the new request and keeps the backed-off worker sleeping. On OEM ROMs such as HiOS, WorkManager jobs are also deferred in the background even without backoff.

## Goals and Non-goals
- **Goal:** Every explicit owner-initiated send runs immediately in-process and replaces any sleeping WorkManager backoff timer.
- **Goal:** Preserve single-flight concurrency safety (no duplicate network submissions) and keep automatic offline retries backed off.
- **Non-goal:** Altering WorkManager backoff policy, payload hashes, or backend idempotency contracts.

## Decisions

### D1. Opt-in `replace: Boolean = false` on `SyncScheduler.enqueueImmediateSync` and `enqueueTextCaptures`
- Add `replace: Boolean = false` to `SyncScheduler.enqueueImmediateSync(context, replace = false)` and `SyncScheduler.enqueueTextCaptures(context, replace = false)`. When `replace` is `true`, enqueue with `ExistingWorkPolicy.REPLACE`; when `false`, keep `ExistingWorkPolicy.KEEP`.
- In `SyncScheduler.enqueueCompletion(context, eventId, delayMillis, continuation = false, refresh = false)`, use `ExistingWorkPolicy.REPLACE` when `!continuation && refresh` so manual refreshes also preempt waiting completion work.
- **Rejected alternative:** Always using `ExistingWorkPolicy.REPLACE` for every caller. Rejected because repeated notifications captured while offline would continuously cancel and reset WorkManager's backoff timer, draining battery with tight retry loops.

### D2. In-process submission on `CompanionViewModel.syncNow()` and owner send actions
- `CompanionViewModel.syncNow()` calls:
  1. `SyncScheduler.enqueueImmediateSync(getApplication(), replace = true)`
  2. `DirectSync.trigger(getApplication())`
  3. `SyncScheduler.enqueueTextCaptures(getApplication(), replace = true)`
  4. In `viewModelScope.launch(Dispatchers.IO)`: `TextCaptures(getApplication()).sendQueued()` plus existing `getRefreshableResults` / `getDueCompletion` completion scheduling.
- Sibling owner actions (`resendIgnored`, `sendLocal`, `saveAndSyncUnsynced`) and `AutoSync.setEnabled(true)` also pass `replace = true` and trigger `DirectSync.trigger()` for immediate delivery.
- **Concurrency safety:**
  - `NotificationSubmission.submitPending()` is guarded by process-wide `submissionMutex.withLock`, so concurrent `DirectSync` and `NotificationSyncWorker` runs serialize cleanly; the second sees no unsynced rows left and exits with `Outcome.NOTHING`.
  - `TextCaptures.attempt()` atomically claims each capture row in Room (`dao.claim(id, now, stale) == 1`) before sending, so concurrent direct `sendQueued()` and `TextCaptureWorker` runs never double-send a typed capture.
  - Both backend endpoints also enforce idempotency (`payload_hash` and `client_capture_id`).
- **Rejected alternative:** Calling `cancelImmediateSync()` before `enqueueImmediateSync()`. Rejected because `ExistingWorkPolicy.REPLACE` is atomic inside WorkManager without creating a cancellation race window.

### D3. Keep `syncNow()` testable via default injectable callbacks
- Inject optional default parameters or test hooks on `SyncScheduler` / `CompanionViewModel` only if needed; keep `SyncScheduler` and `AutoSync` public signatures backwards-compatible via default parameter `replace: Boolean = false`.

## Risks and Rollback
- **Risk:** `ExistingWorkPolicy.REPLACE` cancels an actively running `NotificationSyncWorker` if the owner taps **"Kirim sekarang"** mid-HTTP request. Mitigation: `DirectSync.trigger()` runs in its own `SupervisorJob` coroutine and `NotificationSubmission` handles `CancellationException` cleanly without marking rows failed; any rows already accepted by the server remain deduplicated by `payload_hash`.
- **Rollback:** Revert the commit; no schema, preference, or wire-format migration is involved.
