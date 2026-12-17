## ADDED Requirements

### Requirement: Consistent Lockscreen Privacy on Companion Alerts
`MappingConfirmationNotifier` and `TransactionNotifier` SHALL set `NotificationCompat.VISIBILITY_PRIVATE` with a generic `publicVersion` containing no amounts, merchant descriptions, or account names, and SHALL suppress posting when their notification channel importance is `IMPORTANCE_NONE`.

#### Scenario: Recorded alert hides amount and account on lockscreen
- **WHEN** `TransactionNotifier.notifyRecorded` posts a recorded transaction alert
- **THEN** the built notification SHALL have `visibility == NotificationCompat.VISIBILITY_PRIVATE`
- **AND** its `publicVersion` SHALL contain a generic message with no Rupiah amount or account label

#### Scenario: Mapping confirmation hides proposal details on lockscreen
- **WHEN** `MappingConfirmationNotifier.post` posts an account confirmation prompt
- **THEN** the built notification SHALL have `visibility == NotificationCompat.VISIBILITY_PRIVATE`
- **AND** its `publicVersion` SHALL contain no Rupiah amount, bank pocket name, or proposed account label
