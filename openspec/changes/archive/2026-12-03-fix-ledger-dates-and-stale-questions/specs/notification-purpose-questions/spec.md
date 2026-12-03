## ADDED Requirements

### Requirement: Deleting a transaction or movement clears linked purpose questions
When a transaction or movement is deleted, the backend SHALL clear `active_question` on any `notification_events` row carrying a `purpose` question for that transaction or movement, and a migration SHALL clear previously orphaned `purpose` questions whose transaction no longer exists.

#### Scenario: Deleting a transaction clears its open purpose question
- **GIVEN** a recorded notification event with an open `purpose` `active_question` linked to transaction `T`
- **WHEN** the owner deletes transaction `T` via `DELETE /api/transactions/{id}`
- **THEN** `notification_events.active_question` for that event SHALL become `NULL` and `GET /api/ingest/notifications/{event_id}/result` SHALL NOT include a `question`

#### Scenario: Deleting a movement clears any linked purpose question
- **GIVEN** a movement whose leg or fee transaction has a linked `purpose` `active_question`
- **WHEN** the owner deletes the movement via `DELETE /api/movements/{id}`
- **THEN** `notification_events.active_question` for any affected event SHALL become `NULL`
