# Tasks: fix-manual-sync-backoff

## 1. Preempt backoff in SyncScheduler and AutoSync

- [ ] 1.1 Update `SyncScheduler.enqueueImmediateSync` and `SyncScheduler.enqueueTextCaptures` in `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SyncScheduler.kt` to accept `replace: Boolean = false` (using `ExistingWorkPolicy.REPLACE` when `true` and `ExistingWorkPolicy.KEEP` when `false`), and update `enqueueCompletion` to use `ExistingWorkPolicy.REPLACE` when `!continuation && refresh`. Update `AutoSync.setEnabled(context, true)` in `AutoSync.kt` to pass `replace = true`. Evidence: Robolectric WorkManager unit tests proving `replace = true` replaces an existing unique work entry (new work UUID, old entry cancelled) while `replace = false` preserves it.

Expected Result: owner-initiated WorkManager calls always replace backed-off jobs while automatic retries preserve backoff.

## 2. Run in-process submission on owner-triggered sends

- [ ] 2.1 Update `CompanionViewModel.syncNow()` in `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/ui/shell/CompanionViewModel.kt` to call `SyncScheduler.enqueueImmediateSync(app, replace = true)`, `DirectSync.trigger(app)`, `SyncScheduler.enqueueTextCaptures(app, replace = true)`, and `TextCaptures(app).sendQueued()` on `Dispatchers.IO`. Update `resendIgnored`, `sendLocal`, and `saveAndSyncUnsynced` to call `DirectSync.trigger(app)` and `SyncScheduler.enqueueImmediateSync(app, replace = true)`. Evidence: unit tests covering `syncNow()` replacing backed-off notification/text-capture work and invoking direct submission, plus existing `AutoSyncTest` and companion tests passing.

Expected Result: tapping "Kirim sekarang" or any single-row send immediately flushes pending notifications and queued typed captures without waiting for WorkManager backoff or OEM job scheduling.

## 3. Verify and deliver

- [ ] 3.1 Run `./gradlew :app:testDebugUnitTest :app:lintDebug :app:assembleDebug` in `mobile/` and `openspec validate --all --strict` in `mobile/`; write `verification.md`.
- [ ] 3.2 After owner acceptance: archive with `cd mobile && openspec archive -y fix-manual-sync-backoff`, commit, push `fix/companion-sync-now-backoff`, open the PR (`gh pr create`), and report its URL.

Expected Result: verified PR ready for owner review and merge (and subsequent `android-vX.Y.Z` tag release by the owner).
