## ADDED Requirements

### Requirement: Idle periodic health and fallback sync run hourly and update existing schedules
While running in the background, `HealthReports.schedulePeriodic` and `SyncScheduler.schedulePeriodicSync` SHALL default to a 60-minute periodic cadence using `ExistingPeriodicWorkPolicy.UPDATE` so upgraded installs replace prior 15-minute schedules without delaying event-driven captures or health reports.

#### Scenario: Periodic health and fallback sync schedule hourly and replace older intervals
- **WHEN** `HealthReports.schedulePeriodic(context)` and `SyncScheduler.schedulePeriodicSync(context)` are invoked after an app upgrade
- **THEN** both unique periodic works SHALL be scheduled with a 60-minute interval using `ExistingPeriodicWorkPolicy.UPDATE`
