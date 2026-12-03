# Verification: fix-companion-alerts-and-wakeups

- **Date:** 2026-12-03
- **Branch:** `fix/companion-alerts-and-wakeups`
- **Base commit:** `c8151f9a`

## Automated Checks

| Check | Command | Result |
| --- | --- | --- |
| Android unit tests | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:testDebugUnitTest` | Passed — 66 suites, 664 tests (`658 passed, 0 failed, 0 errors, 6 skipped`), including all 4 new tests in `CompanionAlertsAndWakeupsTest` |
| Android lint | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:lintDebug` | Passed (0 errors) |
| Debug APK build | `cd mobile && ANDROID_HOME=/Users/enrico/Library/Android/sdk ./gradlew :app:assembleDebug` | Passed |
| Mobile OpenSpec strict validation | `cd mobile && openspec validate --all --strict` | Passed — 11 passed, 0 failed |

## Coverage Summary

- `CompanionAlertsAndWakeupsTest.recordedAlertUsesIndonesianCopyAndDeepLinksToRowDetail`: proves recorded alerts use Indonesian channel (`Notifikasi Transaksi`) and title copy, and populate `MappingConfirmationNotifier.EXTRA_ROW_ID` + unique `cft://recorded/<rowId>/...` URI on the content `PendingIntent`.
- `CompanionAlertsAndWakeupsTest.bodyFormattingNeverPrintsNullAcrossTransactionTypes`: proves null-safe formatting across income, expense, movement, and investment alert types with zero `"null"` text.
- `CompanionAlertsAndWakeupsTest.foregroundActivitySilencesCompanionAlertsAndQuestions`: proves `ForegroundState.setForeground(true)` silences both recorded alerts and confirmation notifications while background mode stays audible.
- `CompanionAlertsAndWakeupsTest.periodicHealthAndSyncScheduleHourlyAndUpdateOlderIntervals`: proves both `HealthReports.schedulePeriodic` and `SyncScheduler.schedulePeriodicSync` schedule 60-minute periodic jobs and replace prior 15-minute schedules via `ExistingPeriodicWorkPolicy.UPDATE`.

## Not Run / Deferred

- Physical device install smoke test on Tecno: deferred until signed APK release after PR merge.
