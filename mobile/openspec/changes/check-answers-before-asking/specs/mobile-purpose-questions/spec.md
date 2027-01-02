## MODIFIED Requirements

### Requirement: Open purpose questions are re-checked until they close
While a recorded row has a valid open purpose question, the companion SHALL keep one result check scheduled: 2 minutes, 10 minutes and 30 minutes after successive results that show the same question open, then with the hourly check of all open items. A different question SHALL start the schedule over. No check of the row alone SHALL be scheduled later than 7 days after capture.

#### Scenario: Question recorded
- **WHEN** a recorded expense result with a valid purpose question is stored
- **THEN** the next result check is scheduled 2 minutes later

#### Scenario: Question still open
- **WHEN** eight successive checks find the same question open
- **THEN** the first three are scheduled 2, 10 and 30 minutes apart, the others happen with the hourly check, and the row stays under "Perlu dijawab"

#### Scenario: Backend asks a new question
- **WHEN** a check returns a different question ID for the row
- **THEN** the row stores the new question and its next check is 2 minutes later

#### Scenario: Seven days after capture
- **WHEN** the next step of a still-open question would fall more than 7 days after the row was captured
- **THEN** no further check of the row alone is scheduled, and it keeps its question under "Perlu dijawab" until an answer or the check of all open items settles it

#### Scenario: Record without a question
- **WHEN** a recorded result carries no purpose question
- **THEN** no follow-up check is scheduled

## ADDED Requirements

### Requirement: Open items are checked together
The companion SHALL check all its open questions and rows under review in one request when the app opens, before the evening reminder, and every hour. It SHALL apply the results together. When the server does not know that request, it SHALL check them one at a time as before.

#### Scenario: Four questions settled on the web
- **GIVEN** four questions open on the phone and answered in Tinjau
- **WHEN** the owner opens the app
- **THEN** one request SHALL be made and all four SHALL leave the list together

#### Scenario: The check takes long
- **WHEN** the response takes more than 3 seconds after opening
- **THEN** "Mengecek jawaban dari web" SHALL give way to the stored questions, which SHALL be updated when it arrives

#### Scenario: Back within a minute
- **WHEN** the owner returns to the app less than a minute after a check
- **THEN** the items SHALL be checked without hiding the questions

#### Scenario: Settled while the owner is answering
- **WHEN** a check finds the question closed whose card the owner is typing in
- **THEN** the card SHALL stay with the typed text and say that it was settled on the web, and the text SHALL NOT be sent

#### Scenario: Typed on Beranda, continued in Tanya
- **WHEN** the owner types an answer on Beranda's card and opens the question sheet, or closes the sheet again
- **THEN** the card in front SHALL hold what was typed last

#### Scenario: Older server
- **WHEN** the server answers 404 or 405
- **THEN** the items SHALL be checked one at a time

### Requirement: The evening reminder counts current questions
The evening reminder SHALL check all open items before it counts. It SHALL NOT be posted when none is left. Offline, it SHALL count the stored questions.

#### Scenario: Everything settled on the web
- **GIVEN** three light questions on the phone, all answered in Tinjau during the day
- **WHEN** the reminder time comes and the phone is online
- **THEN** no reminder SHALL be posted

#### Scenario: One left
- **WHEN** two of the three are settled
- **THEN** the reminder SHALL say that one question waits

#### Scenario: Offline
- **WHEN** the check cannot reach the server within 10 seconds
- **THEN** the reminder SHALL count the stored questions

#### Scenario: Settled after the reminder was shown
- **WHEN** a later check leaves no light question open
- **THEN** a reminder still shown SHALL be removed
