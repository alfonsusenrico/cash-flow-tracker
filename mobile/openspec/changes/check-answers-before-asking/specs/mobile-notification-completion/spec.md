## MODIFIED Requirements

### Requirement: Open confirmations are re-checked until they close
While a row awaits confirmation (an account-mapping, sender or Jago source-pocket question), the companion SHALL keep one result check scheduled on the same schedule as an open purpose question: 2 minutes, 10 minutes and 30 minutes after successive results that show the same question, none later than 7 days after capture, then with the hourly check of all open items. A different question SHALL start the schedule over.

#### Scenario: Source-pocket question stored
- **WHEN** a `needs_confirmation` result with a valid Jago source-pocket question is stored
- **THEN** its confirmation notification is posted once and the next result check is scheduled 2 minutes later

#### Scenario: Same confirmation still open
- **WHEN** a check returns the same confirmation question
- **THEN** no second confirmation alert is posted and the next check is 10 minutes later

#### Scenario: Backend asks a new confirmation question
- **WHEN** a check returns a confirmation with a different question ID
- **THEN** the next check is 2 minutes later

### Requirement: A failed re-check leaves an open question unchanged
A failed result check of a row with an open purpose question or an open confirmation SHALL NOT change the row's status, error, question or stored result. For a check of that row alone, a network failure, 429 or 5xx SHALL move the check one step along the schedule; any other failure SHALL stop the row's own checks until the next refresh. A failed check of all open items SHALL NOT change any row or its schedule.

#### Scenario: Server unavailable during a follow-up
- **WHEN** a follow-up check of a recorded row with an open purpose question gets 503
- **THEN** the row stays `recorded` with its question and the next check moves one step along the schedule

#### Scenario: Credentials rejected during a refresh
- **WHEN** a refresh of that recorded row alone gets 401
- **THEN** the row stays `recorded` with its question, shows no error, and has no next check

#### Scenario: Credentials rejected while a confirmation is open
- **WHEN** a check of a row awaiting a source-pocket confirmation gets 401
- **THEN** the row stays `needs_confirmation` with its question and its error code, and has no next check

#### Scenario: The check of all open items fails
- **WHEN** the request for all open items gets 401, 422, 429 or 503, an unreadable answer, or no connection
- **THEN** every row keeps its status, question, result and next check

#### Scenario: The tracker does not know an event
- **WHEN** the answer for all open items lists a row's event as missing
- **THEN** that row keeps its question and its own checks stop, and the other rows follow their results

### Requirement: Opening the app checks open questions
When the app comes to the foreground with a server address and API key set, the companion SHALL at once check the result of at most 50 rows of the current pairing that have an open question (a recorded row with an open purpose question, answered on the phone or not, or a row awaiting confirmation), together with the recent review results. It SHALL run whatever the auto-sync switch says: it sends no capture and only reads results of accepted events. A row that changed while the request ran SHALL keep its newer state.

#### Scenario: App opened with open and settled rows
- **WHEN** the app opens with one unanswered purpose question, one purpose question with a queued answer, one row awaiting confirmation, a recorded row without a question, a queued row, and a purpose question from another pairing
- **THEN** one request names exactly the three open questions of the current pairing

#### Scenario: App opened without credentials
- **WHEN** the app opens while no API key is set
- **THEN** no result is checked

#### Scenario: Answered on the phone while the check runs
- **WHEN** an answer from the phone is accepted after the request was sent, and the response still shows the question open
- **THEN** the row stays answered

### Requirement: Opening the app re-reads recent review results
The check of all open items SHALL also read the result of at most 50 rows, newest first, that are `needs_review` or `failed`, belong to the current pairing, have a backend event, were captured in the last 30 days, have no owner label set on the phone and no unsent reply. The refreshed result SHALL be applied as any other result.

#### Scenario: Noise ignored on the server later
- **WHEN** the app opens and a row stored as `needs_review` now has an `ignored` result on the server
- **THEN** the row becomes `ignored` and leaves the main list and the review filter like any other ignored row

#### Scenario: Review settled as a record on the server
- **WHEN** the app opens and a row stored as `needs_review` now has a recorded result
- **THEN** the row becomes `recorded` with that result, and its record alert follows the usual alert rules

#### Scenario: Server outcome unchanged
- **WHEN** the re-read returns the same `needs_review` result
- **THEN** the row keeps its status and error code, and no further lookup is scheduled for it

#### Scenario: Rows that are not re-read
- **WHEN** the app opens with review rows that are older than 30 days, belong to another pairing, carry an owner label, or have an unsent reply
- **THEN** those rows are not re-read

#### Scenario: More than fifty review rows
- **WHEN** 55 review rows qualify
- **THEN** only the 50 newest are re-read
