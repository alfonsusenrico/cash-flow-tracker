## ADDED Requirements

### Requirement: Deleted Notifications Stay Deleted
A notification the owner deleted on the phone SHALL NOT be sent and SHALL NOT return to any list or post an alert, whatever the server answers later. Only "Urungkan" SHALL bring it back. A send that had already started SHALL NOT be recalled, and its record in the tracker SHALL stay unchanged.

#### Scenario: Deleted while being sent
- **GIVEN** a notification whose send has started
- **WHEN** the owner deletes it and the server then answers `recorded`
- **THEN** it SHALL stay deleted, no alert SHALL be posted, and the tracker's record SHALL stay

#### Scenario: Check fails after the deletion
- **GIVEN** a notification the server is still processing
- **WHEN** the owner deletes it while a check is running and that check fails
- **THEN** it SHALL stay deleted and no further check SHALL be scheduled

#### Scenario: Saved answer delivered after the deletion
- **GIVEN** an answer saved while the phone was offline
- **WHEN** the owner deletes the notification and the answer is then delivered
- **THEN** the server SHALL receive the answer once, and the notification SHALL stay deleted

### Requirement: Undo Shows the Current Result
"Urungkan" SHALL restore the row and then ask the tracker for its current result, or send the row when it was never sent. A kept row SHALL only be restored. Offline, the row SHALL show its earlier status until the next sync.

#### Scenario: Reply arrived before the undo
- **GIVEN** a notification deleted during its send, which the server then recorded
- **WHEN** the owner taps "Urungkan"
- **THEN** the row SHALL return and show the recorded transaction, and the tracker SHALL hold one record

#### Scenario: Kept row
- **WHEN** the owner deletes a row under "Di ponsel" and taps "Urungkan"
- **THEN** the row SHALL return to "Di ponsel" and SHALL NOT be sent
