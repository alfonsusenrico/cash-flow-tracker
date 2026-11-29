# Tasks: fix-manual-sync-backoff

## 1. Preempt backoff in SyncScheduler and AutoSync

- [ ] 1.1 Update `SyncScheduler.enqueueImmediateSync`, `enqueueTextCaptures`, and `enqueueSenderReply` in `SyncScheduler.kt` to accept `replace: Boolean = false` (`ExistingWorkPolicy.REPLACE` when `replace && !continuation`, `KEEP` otherwise), and update `enqueueCompletion` to use `REPLACE` when `!continuation && refresh`. Update `AutoSync.setEnabled(context, true)` to pass `replace = true` and trigger `DirectSync.trigger(context)`. Evidence: Robolectric WorkManager unit tests proving `replace = true` replaces existing backed-off unique work (new work ID, old cancelled) while `replace = false` preserves it.

Expected Result: owner-initiated WorkManager calls preempt sleeping backoff timers across all three outboxes while automatic retries keep backoff.

## 2. Direct single-flight delivery & recovery for question replies

- [ ] 2.1 Create `SenderReplyDelivery.kt` with per-`replyId` `Mutex` single-flight delivery for `sender`, `source_pocket`, and `purpose` (delegating to `PurposeAnswers.deliver`), plus `DirectSync.trigger(context)` after `confirmSender`/`confirmSourcePocket` returns `queued`/`processing`. Delegate `SenderReplyWorker.doWork()` to `SenderReplyDelivery`. Update `SenderReplies.kt`, `SourcePocketReplies.kt`, and `PurposeAnswers.kt` to trigger in-process delivery on enqueue, add `SenderReplies.flushNow()`, and update `SenderReplies.recover()` to replace-schedule and directly deliver overdue replies. Evidence: Robolectric tests with MockWebServer proving an unknown-sender (`Catat tanpa nama`) reply delivers immediately in-process, concurrent direct + worker runs send only once, `flushNow()` preempts a future `nextAttemptAt` and delivers, and overdue `recover()` delivers immediately.

Expected Result: sender, source-pocket, and purpose replies deliver immediately without stalling behind WorkManager backoff or HiOS job deferral.

## 3. Wire syncNow, owner send actions, and queued-reply UI retry

- [ ] 3.1 Update `CompanionViewModel.syncNow()` to flush pending notifications (`DirectSync.trigger` + `replace = true`), queued typed captures (`TextCaptures.sendQueued` + `replace = true`), and pending question replies (`SenderReplies.flushNow`), plus completion refreshes. Update `resendIgnored`, `sendLocal`, and `saveAndSyncUnsynced` to trigger `DirectSync.trigger` + `replace = true`, and add `flushPendingReplies()`. Update `SenderQuestionControls`, `SourcePocketQuestionControls`, and `PurposeQuestionControls` (and their callers in `QuestionsScreen`, `DetailScreen`, `HubPanels`) to display a ghost `"Kirim sekarang"` button while `replyState in setOf("queued", "waiting_auth")`. Evidence: unit/UI tests verifying `"Kirim sekarang"` renders on queued replies, invokes flush, and `syncNow()` flushes all three outboxes.

Expected Result: tapping "Kirim sekarang" on the hub, Settings, or a queued question immediately flushes every stuck item.

## 4. Verify and deliver

- [ ] 4.1 Run `ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:testDebugUnitTest :app:lintDebug :app:assembleDebug` in `mobile/` and `openspec validate --all --strict` in `mobile/`; write `verification.md`.
- [ ] 4.2 After owner acceptance: archive with `cd mobile && openspec archive -y fix-manual-sync-backoff`, commit, push `fix/companion-sync-now-backoff`, open the PR (`gh pr create`), and report its URL.

Expected Result: verified PR ready for owner review, merge, and `android-vX.Y.Z` tag release.
