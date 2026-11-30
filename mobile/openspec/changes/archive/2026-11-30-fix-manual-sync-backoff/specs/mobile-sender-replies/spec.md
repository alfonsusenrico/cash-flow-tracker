## ADDED Requirements

### Requirement: Replies deliver immediately in-process and can be flushed when queued
When the owner submits a sender, source-pocket, or purpose answer, the companion SHALL persist it and start in-process delivery immediately, with WorkManager as fallback and in-process completion polling after `queued`/`processing` results. While a reply stays `queued` or `waiting_auth`, Tanya and Rincian SHALL show a "Kirim sekarang" action to flush pending replies, and `syncNow` SHALL preempt any delayed retry timers.

#### Scenario: Unknown-sender reply delivers immediately without waiting on WorkManager
- **WHEN** the owner taps `Catat tanpa nama` while the tracker is reachable
- **THEN** the reply is persisted and delivered immediately in-process without waiting for WorkManager scheduling, and completion polling updates the row to `recorded`

#### Scenario: Queued reply stuck in retry backoff is flushed on Kirim sekarang
- **GIVEN** a sender reply (`action = "unknown"`) failed offline and is queued with a future `next_attempt_at` and a delayed `sender_reply_<id>` WorkManager job
- **WHEN** connectivity returns and the owner taps `Kirim sekarang` on the queued question or on the hub
- **THEN** the companion SHALL clear the retry delay, replace the delayed WorkManager job with an immediate one, and deliver the reply immediately in-process

#### Scenario: Overdue queued reply recovers immediately on app start
- **GIVEN** a queued reply whose `next_attempt_at` is already in the past after process death or OEM job deferral
- **WHEN** the companion app starts and runs recovery
- **THEN** the companion SHALL replace any stale WorkManager job with a zero-delay run and trigger direct delivery
