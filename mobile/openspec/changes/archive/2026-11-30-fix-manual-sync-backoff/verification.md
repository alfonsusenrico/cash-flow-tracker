# Verification: fix-manual-sync-backoff

- **Date:** 2026-11-30
- **Branch:** `fix/companion-sync-now-backoff`
- **Base commit:** `6aa998c3`

## Automated Checks

| Check | Command | Result |
| --- | --- | --- |
| Android unit tests | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:testDebugUnitTest` | Passed — 65 suites, 660 tests (`654 passed, 0 failed, 0 errors, 6 skipped`), including all 5 new tests in `ManualSyncPreemptionTest` |
| Android lint | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:lintDebug` | Passed (0 errors) |
| Debug APK build | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:assembleDebug` | Passed |
| Mobile OpenSpec strict validation | `cd mobile && openspec validate --all --strict` | Passed — 11 passed, 0 failed |

## Coverage Summary

- `ManualSyncPreemptionTest.replacePreemptsExistingWorkWhileKeepPreservesIt`: proves `replace = true` replaces existing unique WorkManager jobs across notification, text-capture, and sender-reply queues while `replace = false` preserves backoff.
- `ManualSyncPreemptionTest.unknownSenderReplyDeliversDirectlyOnceAndPollsWhenQueued`: proves answering `"Catat tanpa nama"` (`action = "unknown"`) delivers directly in-process over HTTP with per-`replyId` single-flight locking (1 HTTP request for 2 concurrent callers) and triggers direct completion polling when the server responds `queued`.
- `ManualSyncPreemptionTest.flushNowAndOverdueRecoverPreemptDelayedReply`: proves `SenderReplies.flushNow()` and overdue `SenderReplies.recover()` reset `nextAttemptAt`, replace delayed WorkManager jobs, and invoke immediate direct delivery.
- `ManualSyncPreemptionTest.syncNowReplacesBackedOffWorkForAllOutboxes`: proves `CompanionViewModel.syncNow()` preempts existing backed-off work for both notification and text-capture outboxes.
- `ManualSyncPreemptionTest.queuedSenderQuestionOffersKirimSekarangButton`: proves queued question cards render `"Balasan tersimpan; menunggu server."` alongside the `"Kirim sekarang"` retry action and invoke the flush callback on tap.

## Not Run / Deferred

- Physical device smoke test on Android: deferred until owner builds/installs the release APK after PR merge.
