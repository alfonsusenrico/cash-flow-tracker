## MODIFIED Requirements

### Requirement: Light questions wait for the evening reminder
Purpose questions ("Apa ini?", including habit guesses) SHALL be light; sender, source-pocket and account questions SHALL be urgent and still interrupt at once. While the evening reminder is on, a recorded transaction with an open purpose question SHALL post one alert that says it needs an answer and offers the answer actions, in place of the recorded alert, and the question SHALL also wait in the app. At the reminder time one summary SHALL list how many light questions wait. Every reply path and the answer-attempt record SHALL stay unchanged.

#### Scenario: Purpose question in the afternoon
- **WHEN** a recorded expense arrives with an open purpose question and the reminder is on
- **THEN** one alert reads "Perlu dijawab" with the amount and account and has the answer actions, no alert says it is recorded, and the question waits under "Perlu dijawab", on the hub and in the question sheet as "Nanti malam · 20.00"

#### Scenario: Urgent question
- **WHEN** a sender question arrives while the reminder is on
- **THEN** its notification with inline reply is posted at once

#### Scenario: Evening summary
- **WHEN** it is 20.00 and three purpose questions wait
- **THEN** one notification says "Ada 3 pertanyaan ringan hari ini" and tapping it opens the question sheet

#### Scenario: Nothing waits
- **WHEN** it is 20.00 and no purpose question waits
- **THEN** no summary is posted and the next evening is planned

## ADDED Requirements

### Requirement: Flagged records are not shown as done
A recorded expense or income whose result has `review_status = needs_review` and no open question SHALL show "Perlu dicek" in the list and on its detail page, with a link to Tinjau, and SHALL NOT show "Tercatat". It SHALL be listed under "Perlu cek" and re-read with the other review rows when the app opens; a failed re-read SHALL change nothing.

#### Scenario: One side of a transfer
- **WHEN** a recorded income waits for its other side and has no question
- **THEN** its row SHALL show "Perlu dicek" and its detail page SHALL link to Tinjau

#### Scenario: Settled on the web
- **WHEN** the next check returns `review_status = reviewed`
- **THEN** the row SHALL show "Tercatat"

#### Scenario: Older server
- **WHEN** the result has no review status
- **THEN** the row SHALL show "Tercatat" as before
