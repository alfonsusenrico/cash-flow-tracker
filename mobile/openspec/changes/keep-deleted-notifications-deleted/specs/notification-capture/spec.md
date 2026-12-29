## ADDED Requirements

### Requirement: Deletions Are Remembered
The phone SHALL remember a notification the owner deleted for 90 days after it was posted, and SHALL NOT capture that posting again in that time. Three days after it was posted the phone SHALL erase its text, amount and stored result, and keep only what identifies the posting. A row with an answer still waiting to be sent SHALL be left alone until the answer is settled.

#### Scenario: Still in the drawer
- **GIVEN** an unsent notification the owner deleted, posted 10 days ago and still in the notification drawer
- **WHEN** Android reconnects the listener and it reads the drawer
- **THEN** the notification SHALL NOT be captured, listed or sent

#### Scenario: Content erased
- **WHEN** a deleted notification was posted more than 3 days ago and the phone cleans up
- **THEN** its text, amount and stored result SHALL be gone from the phone

#### Scenario: Same wording, new payment
- **GIVEN** a deleted notification
- **WHEN** the bank posts a new notification with the same text at a later time
- **THEN** it SHALL be captured as a new one

## MODIFIED Requirements

### Requirement: The owner can send a kept notification
The Aktivitas feed SHALL list kept notifications under "Di ponsel", and each kept notification's detail page SHALL offer "Kirim ke Tracker". That action SHALL change the row to the send outcome with an owner reason, and submit it with the next sync. Kept rows the owner did not delete SHALL be removed 7 days after they were posted.

#### Scenario: Owner sends a kept notification
- **WHEN** the owner taps "Kirim ke Tracker" on a kept row
- **THEN** the row SHALL leave the "Di ponsel" list and be submitted to the tracker.

#### Scenario: Kept rows expire
- **WHEN** a kept row was posted more than 7 days ago and has not been sent
- **THEN** the listener SHALL delete it.
