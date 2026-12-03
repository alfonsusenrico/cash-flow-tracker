# Proposal: fix-companion-alerts-and-wakeups

Approved by owner on 2026-12-03.

## Why

Auditing real companion usage on Android (`v2.4.6`) uncovered four polish and reliability bugs:
1. Tapping a recorded-transaction alert opens the generic Hub instead of that transaction's `DetailScreen`, forcing manual hunting when fixing a fresh capture.
2. `TransactionNotifier` still hardcodes English titles/channel text (`"Expense recorded"`, `"Transaction Alerts"`) and formats income without null guards (`"${item.target} • ${item.description}"`).
3. Companion alerts and questions still chime audibly while `MainActivity` is already open in the foreground.
4. Two independent 15-minute periodic WorkManager jobs (`NotificationSyncWorker` and `HealthReportWorker`) wake the radio ~8 times/hour even while idle, despite immediate `DirectSync` on capture and a 24-hour server staleness window.

## What Changes

- Deep-link `TransactionNotifier.notifyRecorded` to `DetailScreen` via `MappingConfirmationNotifier.EXTRA_ROW_ID` and a unique `cft://recorded/<rowId>/<recordKey>` intent URI.
- Localize `TransactionNotifier` channel name, description, and titles to Indonesian and make body formatting null-safe across every transaction type.
- Track foreground activity state (`ForegroundState`) from `MainActivity.onResume`/`onPause` and silence companion notifications while the app is actively on screen.
- Relax periodic `HealthReportWorker` and fallback `NotificationSyncWorker` cadence from 15 minutes to 60 minutes using `ExistingPeriodicWorkPolicy.UPDATE` so upgraded installs replace prior 15-minute schedules.

## Capabilities

- `mobile-notification-completion`
- `companion-health-reporting`

## Impact

- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/MainActivity.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/ForegroundState.kt` (new)
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/TransactionNotifier.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/PurposeQuestionNotifier.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/SenderConfirmationNotifier.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/SourcePocketConfirmationNotifier.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/service/MappingConfirmationNotifier.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/NotificationResults.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/sync/SyncScheduler.kt`
- `mobile/app/src/main/java/com/alfonsusenrico/financialtracker/listener/data/health/HealthReports.kt`
- Unit tests under `mobile/app/src/test/`
