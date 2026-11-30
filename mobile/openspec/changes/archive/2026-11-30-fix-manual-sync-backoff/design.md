# Design: fix-manual-sync-backoff

## Context
Two field incidents on Android `2.4.5` (HiOS) traced to the same architectural gap across all three companion outboxes (`raw_notifications`, `text_captures`, `sender_replies`):

1. After a multi-hour internet outage, `IMMEDIATE_SYNC_WORK` and `TEXT_CAPTURE_WORK` sat in WorkManager exponential backoff (up to 5h). Tapping **"Kirim sekarang"** called `enqueueImmediateSync()` and `enqueueTextCaptures()` with `ExistingWorkPolicy.KEEP` and never invoked in-process submission, so WorkManager dropped the request and zero `POST /api/ingest/notifications` requests left the phone.
2. A sender confirmation (`action = "unknown"`, *"Catat tanpa nama"*) stayed permanently on *"Balasan tersimpan; menunggu server."* with zero `POST /api/ingest/notifications/<id>/confirm-sender` ever reaching the server. `SenderReplies`, `SourcePocketReplies`, and `PurposeAnswers` have no direct in-process delivery (relying solely on WorkManager `SenderReplyWorker`), `SenderReplyWorker` retries with up to a 1-hour `initialDelay`, `CompanionViewModel.syncNow()` ignores `sender_replies`, `SenderReplies.recover()` uses `nextAttemptAt - now` with `ExistingWorkPolicy.KEEP`, and the question controls hide all buttons once `replyState == "queued"`.

## Goals and Non-goals
- **Goal:** Deliver all owner-initiated sends and question replies immediately in-process while retaining WorkManager as the durable offline fallback.
- **Goal:** Allow every explicit owner action (**"Kirim sekarang"**, **"Coba lagi"**, **"Kirim ke Tracker"**, **"Kirim ulang"**, queued-reply retry) to preempt any sleeping WorkManager backoff timer across all three outboxes.
- **Goal:** Keep automatic background retries backed off and preserve single-flight concurrency safety.
- **Non-goal:** Altering backend APIs, DB schema, or WorkManager's offline backoff curve.

## Decisions

### D1. Shared single-flight `SenderReplyDelivery` for direct delivery and `SenderReplyWorker`
- Extract the delivery body of `SenderReplyWorker` into `SenderReplyDelivery(context, db)` with a per-`replyId` `Mutex` (`ConcurrentHashMap<String, Mutex>`), delegating `PurposeAnswers.KIND` to `PurposeAnswers.deliver(replyId)` inside the same per-reply lock.
- Expose `SenderReplyDelivery.trigger(context, replyId)` which runs `deliver(replyId)` on an internal `CoroutineScope(SupervisorJob() + Dispatchers.IO)`.
- `SenderReplyWorker.doWork()` simply calls `SenderReplyDelivery(applicationContext).deliver(replyId)`.
- When `confirmSender` or `confirmSourcePocket` succeeds and the saved row is `queued` or `processing`, `SenderReplyDelivery` both enqueues `SyncScheduler.enqueueCompletion(context, eventId, 0, continuation = true)` AND triggers `DirectSync.trigger(context)` (which polls `getAwaitingResult` in-process!) so the phone transitions to `recorded` immediately even when HiOS defers WorkManager.
- **Concurrency safety:** The per-`replyId` `Mutex` ensures that if direct delivery and `SenderReplyWorker` start simultaneously, the second waits for the first, re-reads the Room row (now `accepted`), and exits immediately without sending a duplicate HTTP call or falsely deferring.

### D2. Direct delivery on enqueue + `SenderReplies.flushNow()` + overdue recovery
- `SenderReplies.enqueue()`, `SourcePocketReplies.enqueue()`, and `PurposeAnswers.enqueue()` keep their exact Room write + notification state + `schedule(...)` contract (preserving all existing unit tests), and also trigger `SenderReplyDelivery.trigger(context, reply.replyId)` unless a test injects a custom `deliver` / `schedule` hook.
- `SenderReplies.flushNow()` loads all `recoverable(prefs.pairingContext)` replies (`queued`, `waiting_auth`), resets `nextAttemptAt = 0` via `dao.defer(reply.replyId, "queued", reply.attempt, 0, reply.errorCode)` (preserving `waiting_auth` recovery when credentials are valid), schedules `SyncScheduler.enqueueSenderReply(context, reply.replyId, 0, replace = true)`, and starts `SenderReplyDelivery.trigger(context, reply.replyId)`.
- `SenderReplies.recover()` checks `val delay = (reply.nextAttemptAt - now).coerceAtLeast(0)`: when `delay == 0L`, it passes `replace = true` and starts `SenderReplyDelivery.trigger(context, reply.replyId)` so overdue replies flush immediately on app launch.

### D3. Opt-in `replace: Boolean = false` in `SyncScheduler`
- Add `replace: Boolean = false` to `enqueueImmediateSync`, `enqueueTextCaptures`, and `enqueueSenderReply`. When `replace && !continuation`, use `ExistingWorkPolicy.REPLACE`; otherwise keep `ExistingWorkPolicy.KEEP` (or `APPEND_OR_REPLACE` for continuations).
- In `enqueueCompletion`, use `ExistingWorkPolicy.REPLACE` when `!continuation && refresh`.
- Automatic offline fallbacks (`DirectSync.runOnce` on `RETRY`, `AutoSync.sendPending` on new capture) keep `replace = false` so repeated offline notifications do not reset WorkManager's backoff timer.

### D4. `CompanionViewModel.syncNow()` flushes all three outboxes + UI retry button on queued replies
- `CompanionViewModel.syncNow()` runs:
  1. `SyncScheduler.enqueueImmediateSync(app, replace = true)` + `DirectSync.trigger(app)`
  2. `SyncScheduler.enqueueTextCaptures(app, replace = true)`
  3. On `Dispatchers.IO`: `TextCaptures(app).sendQueued()`, `SenderReplies(app, db).flushNow()`, and existing refresh/due completion scheduling.
- Sibling owner actions (`resendIgnored`, `sendLocal`, `saveAndSyncUnsynced`) and `AutoSync.setEnabled(true)` also call `DirectSync.trigger(app)` and pass `replace = true`.
- `SenderQuestionControls`, `SourcePocketQuestionControls`, and `PurposeQuestionControls` gain an optional `onRetryPending: (() -> Unit)? = null` callback. When `replyState in setOf("queued", "waiting_auth") && canAnswer && onRetryPending != null`, render a `ButtonKind.GHOST` `"Kirim sekarang"` button beneath the status line. Wire it in `QuestionsScreen`, `DetailScreen`, and `HubPanels` to `viewModel.flushPendingReplies()` (which runs `SenderReplies.flushNow()` + completion refresh).

## Risks and Rollback
- **Risk:** Existing Robolectric tests (such as `SenderAnswerPathTest`) use an unreachable `http://127.0.0.1:1` endpoint and assert that `SenderReplies.enqueue()` leaves `state == "queued"` and notification text `"Balasan tersimpan; menunggu server."`. Because `SenderReplyDelivery.deliver()` on `IOException` keeps `state = "queued"` without overwriting the notification text, and `SenderReplies` accepts an injectable `deliver` lambda defaulting to `SenderReplyDelivery::trigger`, existing tests remain deterministic and unaffected.
- **Rollback:** Revert the branch; no Room migration, preference format change, or backend change is required.
