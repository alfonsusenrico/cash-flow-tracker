## MODIFIED Requirements

### Requirement: Capture-Only Ingest
A notification whose `post_time` falls inside one of its owner's session windows SHALL be stored with its raw fields, tagged with the session and set to `ignored` with `error_code` `test_session`. It SHALL NOT be interpreted, booked, paired, asked about or learned from, now or later, and the database SHALL reject any transaction or movement on a tagged event. A message that delivers a one-time code SHALL get the same answer but SHALL NOT be stored.

#### Scenario: Movement during a session
- **GIVEN** an open session
- **WHEN** myBCA and GoPay report the same Rp 5.000 transfer
- **THEN** both SHALL be stored and tagged, and no transaction, movement, Tinjau item, question, merchant memory or habit SHALL be created

#### Scenario: Late upload of a session notification
- **GIVEN** a session that ended at 18.30
- **WHEN** a notification posted at 18.10 arrives at 19.00
- **THEN** it SHALL be stored as capture-only and never booked

#### Scenario: Nothing processes a tagged event later
- **GIVEN** a tagged event
- **WHEN** the worker, the deferred pairing pass, the linked-report rule, retry, resolve or a confirmation runs
- **THEN** none SHALL change it, and an attempt to set its transaction SHALL fail the database check

#### Scenario: Normal capture resumes
- **WHEN** a notification posted after the session's end arrives
- **THEN** it SHALL follow normal processing

#### Scenario: One-time code during a session
- **WHEN** a message that delivers a one-time code arrives during a session
- **THEN** the response SHALL be `ignored` with `test_session`, and no event SHALL be stored
