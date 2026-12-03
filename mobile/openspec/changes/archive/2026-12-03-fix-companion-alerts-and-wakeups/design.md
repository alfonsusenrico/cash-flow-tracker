# Design: fix-companion-alerts-and-wakeups

## Technical Strategy

1. **Deep-linking recorded transaction alerts (`TransactionNotifier` + `NotificationResults`):**
   - Extend `TransactionNotifier.notifyRecorded(context, item, activeOnly = false, rowId: Long? = null)` and `NotificationResults.postAlert` to pass `row.id`.
   - When `rowId != null`, attach `putExtra(MappingConfirmationNotifier.EXTRA_ROW_ID, rowId)` and set `data = Uri.parse("cft://recorded/$rowId/${Uri.encode(item.recordKey)}")` so Android distinguishes pending intents across notifications and `MainActivity.openRequested` opens `DetailScreen` directly via `viewModel.requestOpen(rowId)`.
   - Keep `rowId = null` default for backward compatibility with existing callers/tests.

2. **Indonesian copy and null-safe formatting in `TransactionNotifier`:**
   - Update channel label to `"Notifikasi Transaksi"` (description `"Menampilkan konfirmasi saat transaksi baru tercatat"`), preserving `CHANNEL_ID = "transaction_alerts"` so user notification settings remain intact.
   - Localize titles:
     - `income` -> `"Pemasukan tercatat • Rp $formattedAmount"`
     - `internal_movement`, `transfer` -> `"Pindah saldo tercatat • Rp $formattedAmount"`
     - `investment` -> `"Investasi tercatat • Rp $formattedAmount"`
     - default (`expense`) -> `"Pengeluaran tercatat • Rp $formattedAmount"`
   - Guard all body segments with `takeIf { !it.isNullOrBlank() }` (`listOfNotNull(...).joinToString(" • ")`) so missing `target`, `source`, or `description` never prints `"null"`.

3. **Foreground notification silencing (`ForegroundState`):**
   - Introduce `object ForegroundState` backed by an `AtomicBoolean(false)` with `setForeground(active: Boolean)` and `isForeground(): Boolean`.
   - Update `MainActivity.onResume()` -> `ForegroundState.setForeground(true)` and `onPause()` -> `ForegroundState.setForeground(false)`.
   - Pass `.setSilent(activeOnly || ForegroundState.isForeground())` in `TransactionNotifier`, `PurposeQuestionNotifier`, `SenderConfirmationNotifier`, `SourcePocketConfirmationNotifier`, and `MappingConfirmationNotifier`.
   - Keeping the notification posted silently preserves existing active-notification replacement slots and tests while preventing sound/heads-up interruptions over an already-open screen.

4. **Idle periodic wakeup reduction (`HealthReports` + `SyncScheduler`):**
   - Change `HealthReports.schedulePeriodic` interval to `60` minutes (`TimeUnit.MINUTES`) with `ExistingPeriodicWorkPolicy.UPDATE` (upgrading existing 15-minute jobs cleanly on existing devices). The web staleness threshold (`STALE_REPORT_MS`) is 24 hours, and event-driven reports still fire on setup, app open, and listener connect/disconnect.
   - Change `SyncScheduler.schedulePeriodicSync` default `intervalMinutes` from `15` to `60` with `ExistingPeriodicWorkPolicy.UPDATE`. Real-time captures continue delivering immediately via `DirectSync` and `enqueueImmediateSync`.

## Guardrails

- No schema or database migrations on Android.
- Preserve `CHANNEL_ID = "transaction_alerts"` and all existing `NotificationChannel` IDs.
- Preserve `NotificationResults` single-flight alert deduplication and active-slot replacement semantics.
- No personal/production data in tests or logs.
