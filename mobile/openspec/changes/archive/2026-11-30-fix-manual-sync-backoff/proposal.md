# Proposal: fix-manual-sync-backoff

**Approval:** Approved by owner on 2026-11-30 (`"ok"`).

## Why
All three companion outboxes (`raw_notifications`, `text_captures`, and `sender_replies` covering sender, source-pocket, and purpose replies) rely on WorkManager jobs that silently stall after an outage or OEM job deferral (such as HiOS):

1. **Notifications & typed captures (`IMMEDIATE_SYNC_WORK`, `TEXT_CAPTURE_WORK`):** When offline, `NotificationSyncWorker` and `TextCaptureWorker` return `Result.retry()`, putting WorkManager into exponential backoff (up to 5 hours). Tapping **"Kirim sekarang"** calls `enqueueImmediateSync()` and `enqueueTextCaptures()` with `ExistingWorkPolicy.KEEP` and does not run `DirectSync.trigger()` or `TextCaptures.sendQueued()`, so WorkManager drops the tap and keeps sleeping.
2. **Question replies (`sender_replies` / `SenderReplyWorker`):** `SenderReplies`, `SourcePocketReplies`, and `PurposeAnswers` never attempt in-process delivery; they only enqueue `SenderReplyWorker`. After an offline failure, `SenderReplyWorker` reschedules with up to a 1-hour `initialDelay`. Once `replyState == "queued"`, the UI shows *"Balasan tersimpan; menunggu server."* and hides all buttons, `CompanionViewModel.syncNow()` never touches `sender_replies`, and cold-start `SenderReplies.recover()` still waits for `nextAttemptAt` with `ExistingWorkPolicy.KEEP`. A sender reply (such as *"Catat tanpa nama"*) can therefore stay stuck on *"Balasan tersimpan; menunggu server."* without ever reaching the server.

## Expected Outcome
- Answering a sender, source-pocket, or purpose question delivers immediately in-process (with completion polling and WorkManager fallback), instead of stalling behind WorkManager deferral.
- Any queued reply card shows a **"Kirim sekarang"** button beneath *"Balasan tersimpan; menunggu server."* so the owner can flush it immediately.
- Tapping **"Kirim sekarang"** (or any owner-initiated send action) flushes all three outboxes (`raw_notifications`, `text_captures`, and `sender_replies`) immediately in-process and replaces any sleeping WorkManager backoff timers.

## What Changes
- **Immediate reply delivery & preemption (`SenderReplyDelivery`, `SenderReplies`, `SourcePocketReplies`, `PurposeAnswers`, `SenderReplyWorker`):**
  - Extract single-flight per-`replyId` delivery logic into `SenderReplyDelivery` (shared by direct in-process delivery and `SenderReplyWorker`) and trigger in-process delivery immediately when a reply is enqueued or flushed, plus in-process completion polling after `confirmSender` / `confirmSourcePocket` returns `queued`/`processing`.
  - Add `SenderReplies.flushNow()` to reset backoff and immediately deliver + replace-enqueue all recoverable `sender_replies` rows (`sender`, `source_pocket`, `purpose`).
  - Update `SenderReplies.recover()` so overdue replies (`nextAttemptAt <= now`) reschedule with `delay = 0, replace = true` and trigger direct delivery on app start.
- **WorkManager preemption (`SyncScheduler`, `AutoSync`):**
  - Add `replace: Boolean = false` to `enqueueImmediateSync()`, `enqueueTextCaptures()`, and `enqueueSenderReply()`, using `ExistingWorkPolicy.REPLACE` when `replace && !continuation` and keeping `ExistingWorkPolicy.KEEP` for automatic background retries.
  - Update `enqueueCompletion()` so manual refresh (`refresh = true`, `!continuation`) uses `ExistingWorkPolicy.REPLACE`.
- **Owner-triggered sync & UI escape hatch (`CompanionViewModel`, question controls):**
  - Update `CompanionViewModel.syncNow()` to flush pending notifications (`DirectSync.trigger` + `replace = true`), queued typed captures (`TextCaptures.sendQueued` + `replace = true`), and pending question replies (`SenderReplies.flushNow`), and update `resendIgnored`, `sendLocal`, and `saveAndSyncUnsynced` to trigger `DirectSync` + `replace = true`.
  - Show a ghost **"Kirim sekarang"** button on `SenderQuestionControls`, `SourcePocketQuestionControls`, and `PurposeQuestionControls` while `replyState` is `"queued"` or `"waiting_auth"` (when `canAnswer` is true) to flush pending replies immediately.
- **Tests:** Add focused Robolectric unit tests for direct reply delivery, queued-reply preemption & recovery, `syncNow()` flushing all three outboxes, and queued-reply UI retry control.

## Non-goals
- Changing WorkManager's automatic exponential backoff curve while offline.
- Changing backend endpoints, database schema, or web frontend code.
- Tagging a signed companion release (the owner tags `android-vX.Y.Z` on `main` after merge).

## Capabilities
- Modified: `mobile-sender-replies`, `notification-capture` (no new project capability added).

## Impact
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SyncScheduler.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SenderReplyDelivery.kt` (new)
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SenderReplyWorker.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SenderReplies.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SourcePocketReplies.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/PurposeAnswers.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/DirectSync.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/AutoSync.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/ui/shell/CompanionViewModel.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/ui/questions/{Sender,SourcePocket,Purpose}QuestionControls.kt` and callers (`QuestionsScreen.kt`, `DetailScreen.kt`, `HubPanels.kt` / `HubScreen.kt`)
- Mobile unit tests under `mobile/app/src/test/`
