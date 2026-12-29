## ADDED Requirements

### Requirement: Dismissing a Held Notification
`POST /api/ingest/notifications/{event_id}/dismiss` SHALL close an owned event in `needs_review`, `needs_confirmation` or `failed` that has no ledger row: it becomes `ignored` with `owner_dismissed`, its open question closes and it is not retried. It SHALL write no ledger row, alias or learned choice. A repeat SHALL return the same result. Any other state SHALL answer 409, and a foreign event 404.

#### Scenario: Dismiss a held notification
- **WHEN** the owner dismisses a `needs_review` event twice
- **THEN** both answers SHALL be `ignored` with `owner_dismissed`, and no transaction SHALL exist for it

#### Scenario: Late answer after a dismissal
- **GIVEN** a dismissed event that had an open sender question
- **WHEN** the phone sends its answer
- **THEN** the answer SHALL be refused with 409 and nothing SHALL be recorded

#### Scenario: Recorded or foreign event
- **WHEN** a recorded event or another user's event is dismissed
- **THEN** the response SHALL be 409 or 404 respectively, and the event SHALL be unchanged

#### Scenario: The phone sends it again
- **WHEN** the phone resubmits a dismissed notification
- **THEN** the result SHALL stay `ignored` and no second event SHALL be stored
