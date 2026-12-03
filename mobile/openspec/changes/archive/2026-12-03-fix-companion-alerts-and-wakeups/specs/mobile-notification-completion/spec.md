## ADDED Requirements

### Requirement: Recorded alerts deep-link to detail in Indonesian and silence in foreground
A recorded-transaction alert SHALL use Indonesian channel and title copy, format body fields without printing `"null"`, attach the captured `rowId` so tapping opens that row's detail screen, and post silently while `MainActivity` is in the foreground.

#### Scenario: Tapping a recorded expense alert opens its detail screen
- **GIVEN** a captured notification row with `id = 42` that resolves to a recorded Rp 50.000 expense on `"BCA Contoh"`
- **WHEN** `TransactionNotifier.notifyRecorded` posts the alert with `rowId = 42`
- **THEN** the notification title SHALL be `"Pengeluaran tercatat • Rp 50.000"`, the content intent SHALL carry `MappingConfirmationNotifier.EXTRA_ROW_ID = 42`, and the intent URI SHALL uniquely identify the row

#### Scenario: Missing optional fields never print literal null
- **GIVEN** an income alert payload where `description` is blank or null
- **WHEN** `TransactionNotifier` builds the notification body
- **THEN** the body SHALL display the account name without `"null"` or dangling bullets

#### Scenario: Foreground companion silences incoming companion notifications
- **GIVEN** `ForegroundState.isForeground()` is `true` while `MainActivity` is resumed
- **WHEN** `TransactionNotifier` or a confirmation/purpose notifier posts a notification
- **THEN** the notification SHALL be built with `setSilent(true)` so it does not chime over the open app
