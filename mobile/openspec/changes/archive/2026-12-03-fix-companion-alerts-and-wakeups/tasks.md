# Tasks: fix-companion-alerts-and-wakeups

## 1. Localize, guard, and deep-link recorded transaction alerts

- [x] 1.1 Update `TransactionNotifier.kt` to use Indonesian channel/title copy, null-safe body formatting across all transaction types, and optional `rowId: Long? = null` populating `MappingConfirmationNotifier.EXTRA_ROW_ID` and a unique `cft://recorded/<rowId>/<recordKey>` URI. Pass `row.id` from `NotificationResults.kt`. Evidence: Robolectric unit tests verifying Indonesian titles, null-safe income/expense bodies, and `EXTRA_ROW_ID` on the content `PendingIntent`.

Expected Result: tapping any recorded alert opens that transaction's detail screen in Indonesian without `"null"` text.

## 2. Silence companion notifications while the app is open

- [x] 2.1 Add `ForegroundState.kt`, update `MainActivity.onResume`/`onPause` to toggle it, and silence notifications when `ForegroundState.isForeground()` is true across `TransactionNotifier`, `PurposeQuestionNotifier`, `SenderConfirmationNotifier`, `SourcePocketConfirmationNotifier`, and `MappingConfirmationNotifier`. Evidence: Robolectric tests verifying notifications set silent while foregrounded and audible while backgrounded.

Expected Result: companion alerts and questions update quietly instead of chiming over an open app screen.

## 3. Relax idle periodic WorkManager wakeups to hourly

- [x] 3.1 Update `HealthReports.schedulePeriodic` and `SyncScheduler.schedulePeriodicSync` to default to 60 minutes with `ExistingPeriodicWorkPolicy.UPDATE`, keeping event-driven `DirectSync` and `HealthReports.request` immediate. Evidence: Robolectric WorkManager test verifying 60-minute periodic interval and replacement of an earlier 15-minute schedule.

Expected Result: idle periodic wakeups drop from 8/hr to 2/hr while preserving immediate capture delivery and 24-hour server health freshness.

## 4. Verify and deliver

- [x] 4.1 Run `ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:testDebugUnitTest :app:lintDebug :app:assembleDebug` and `openspec validate --all --strict` in `mobile/`; write `verification.md`.
- [x] 4.2 After owner acceptance: archive with `cd mobile && openspec archive -y fix-companion-alerts-and-wakeups`, commit, push `fix/companion-alerts-and-wakeups`, and report the pushed branch.

Expected Result: verified branch ready for owner review, PR merge, and signed APK release.
