## ADDED Requirements

### Requirement: Results of Several Notifications
`POST /api/ingest/notifications/results` SHALL accept 1 to 100 event ids and return the current result of each event the caller owns, in the form of the single result request, plus the ids it could not find. It SHALL NOT change any event, question or transaction that the single request would not change.

#### Scenario: Questions answered on the web
- **GIVEN** three events whose questions were open on the phone, two of them answered on the web since
- **WHEN** the companion requests all three
- **THEN** one response SHALL return two results without a question and one with its question

#### Scenario: Another owner's event
- **WHEN** the list holds an id of another owner and an unknown id
- **THEN** both SHALL be listed as missing and the caller's own results SHALL be returned

#### Scenario: Invalid list
- **WHEN** the list is empty, holds more than 100 ids, or holds something that is not an id
- **THEN** the response SHALL be 422

#### Scenario: Older companion
- **WHEN** an event was captured by companion 1.7.0
- **THEN** its result SHALL have no question or review status, as in the single request
