## ADDED Requirements

### Requirement: Owner-triggered sends preempt WorkManager backoff and run immediately
When the owner explicitly triggers a send ("Kirim sekarang", "Coba lagi", "Kirim ke Tracker", "Kirim ulang", or sending an unsent row from Rincian), the companion SHALL start in-process submission immediately and enqueue WorkManager fallback with `ExistingWorkPolicy.REPLACE` to preempt any sleeping backoff timer. Manual refreshes (`refresh = true`, non-continuation) SHALL also use `REPLACE`. Automatic background retries SHALL keep `ExistingWorkPolicy.KEEP`.

#### Scenario: Kirim sekarang sends immediately even when immediate sync is backed off
- **GIVEN** `IMMEDIATE_SYNC_WORK` is already enqueued in WorkManager waiting on retry backoff after an outage
- **WHEN** the owner taps "Kirim sekarang"
- **THEN** the companion SHALL start `DirectSync` immediately and replace `IMMEDIATE_SYNC_WORK` with a fresh un-delayed request

#### Scenario: Kirim sekarang flushes queued typed captures even when text-capture work is backed off
- **GIVEN** `TEXT_CAPTURE_WORK` is already enqueued in WorkManager waiting on retry backoff
- **WHEN** the owner taps "Kirim sekarang"
- **THEN** the companion SHALL attempt queued typed captures immediately in-process and replace `TEXT_CAPTURE_WORK` with a fresh un-delayed request

#### Scenario: Sending a kept, ignored, or edited unsent notification preempts backoff
- **GIVEN** `IMMEDIATE_SYNC_WORK` is waiting on retry backoff
- **WHEN** the owner taps "Kirim ke Tracker", "Kirim ulang", or saves and sends an unsent row from Rincian
- **THEN** the companion SHALL trigger `DirectSync` and replace `IMMEDIATE_SYNC_WORK` with a fresh request

#### Scenario: Automatic offline retries keep existing backoff work
- **GIVEN** `IMMEDIATE_SYNC_WORK` is already enqueued waiting on retry backoff
- **WHEN** an automatic fallback calls `enqueueImmediateSync(context)` without `replace = true`
- **THEN** WorkManager SHALL keep the existing work entry instead of replacing it
