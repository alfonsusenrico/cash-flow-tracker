## MODIFIED Requirements

### Requirement: Review Summary
`GET /api/review/summary` SHALL return, for the authenticated owner, `attention` (expense and income rows with `review_status = needs_review` or an open purpose question, plus `held`), `held` (notifications without a ledger row that need the owner) and `unreviewed` (`auto` rows without an open question). The navigation SHALL show a "Tinjau" entry linking to `/review` with the `attention` count as a badge whose number is also announced in words.

#### Scenario: Badge count
- **GIVEN** one open purpose question, two rows awaiting a counterpart, one ambiguous credit and two automatic merchant rows
- **WHEN** the summary is requested
- **THEN** `attention` SHALL be 4 and `unreviewed` 2.

#### Scenario: Held notification in the badge
- **GIVEN** one row that needs review and one notification held in `needs_review`
- **WHEN** the summary is requested
- **THEN** `attention` SHALL be 2 and `held` 1

### Requirement: Triage Folders and Counts
Tinjau SHALL show a folder rail under a "Folder" label: "Semua", "Belum dikenali", "Perlu jawaban", "Pindah saldo belum lengkap" (awaiting and ambiguous legs) and "Belum dicatat" (held notifications), each with a right-aligned count, then a rule and the optional folders. "Semua" SHALL be the default and SHALL list the needed four in that order. A folder without items SHALL be hidden unless it is "Semua" or current. Without truncation, the four counts SHALL add up to `attention`. The hero SHALL show no amount.

#### Scenario: Counts match the badge
- **GIVEN** one open question, two needs-review rows in one group, one awaiting send and one ambiguous credit
- **WHEN** Tinjau loads
- **THEN** the folders SHALL read Belum dikenali 1, Perlu jawaban 2 and Pindah saldo belum lengkap 2, the hero and the sidebar badge SHALL both read 5, and "Semua" SHALL list four items

#### Scenario: Folder filter
- **WHEN** the owner chooses "Pindah saldo belum lengkap"
- **THEN** only the awaiting and ambiguous legs SHALL be listed, and the folder SHALL be marked current with the straight selection bar beside its fill

#### Scenario: Empty folders hidden
- **GIVEN** no open question and no optional item
- **WHEN** Tinjau loads with items in "Perlu jawaban"
- **THEN** the rail SHALL show "Semua" and "Perlu jawaban" with their counts, and SHALL NOT show "Belum dikenali", the rule or any optional folder

#### Scenario: Optional folder chosen
- **GIVEN** three pending history suggestions and nothing that needs the owner
- **WHEN** the owner chooses "Saran" below the rule
- **THEN** its count SHALL read 3, it SHALL be marked current, and its items SHALL be listed with the caption that they are not counted as needing an answer

#### Scenario: Phone folders
- **WHEN** Tinjau opens at 390 px
- **THEN** the folders SHALL be one line of 44 px chips that scrolls sideways inside its box, the current chip SHALL be marked by its fill and edge without a coloured bar, and the page SHALL NOT scroll horizontally at 390 or 320 px

### Requirement: Tinjau Deep Links
`/review?item=<transaction id>` SHALL select the item that contains that transaction. `folder=apa|jawab|pindah|catat|saran|otomatis|tunggu`, or else the legacy hashes `#review-questions`, `#review-groups`, `#review-awaiting` and `#review-ambiguous`, SHALL choose its folder. An id that is no longer waiting SHALL open the folder at its first item and say so.

#### Scenario: Link from Kerjakan dulu
- **WHEN** the owner follows Beranda's "Pasangkan" link `/review?item=<send id>#review-awaiting`
- **THEN** Tinjau SHALL open "Pindah saldo belum lengkap" with that send selected and its heading focused

#### Scenario: Resolved meanwhile
- **WHEN** the owner opens `/review?item=<id>#review-questions` for a question already answered
- **THEN** "Belum dikenali" SHALL open at its first item, or "Semua sudah ditinjau" if empty, with the message that the item was already resolved

## ADDED Requirements

### Requirement: Held Notifications in the Queue
`GET /api/review/queue` SHALL return under `held` the owner's newest 200 notifications in `needs_review`, `needs_confirmation` or `failed` without a ledger row, each with its app, time, captured text, amount and direction when known, reason code, open question and accepted actions. A `failed` event the worker will still retry SHALL be marked `retrying`. `counts.held` and `counts.retrying` SHALL cover all of them. Second observations SHALL stay in their own section.

#### Scenario: Reason and actions
- **GIVEN** a notification held as `settlement_unproven` and a Jago payment waiting for its source pocket
- **WHEN** the queue is requested
- **THEN** the first SHALL offer retry, manual recording and dismissal, and the second its pocket question and no manual recording

#### Scenario: Automatic retry is not work
- **GIVEN** a `failed` event with attempts left inside the retry window
- **WHEN** the queue and the summary are requested
- **THEN** it SHALL be `retrying` and SHALL NOT count in `held` or `attention`

#### Scenario: Retries used up
- **GIVEN** a `failed` event whose attempts or retry window ran out, or that needs AI while AI is unavailable
- **WHEN** the queue is requested
- **THEN** it SHALL count in `held`

#### Scenario: Another owner
- **WHEN** another user requests the queue or the summary
- **THEN** the event SHALL NOT be listed or counted

### Requirement: Answering a Held Notification on Tinjau
Tinjau SHALL show a held notification with its app, time, amount if known, captured text and the reason in the interface language. It SHALL offer only the server's actions as numbered answers: the open question's choices, "Proses ulang", "Catat manual" and "Abaikan". They SHALL use the same endpoints as the phone. Retrying notifications SHALL be in the optional folder "Diulang otomatis", outside "Semua". While balances are hidden the captured text SHALL be hidden.

#### Scenario: Record by hand
- **WHEN** the owner chooses "Catat manual" and saves a type, account and category
- **THEN** one resolve request SHALL be sent, the amount SHALL be asked only when it is not known, and the next item SHALL be focused

#### Scenario: Dismiss needs a confirmation
- **WHEN** the owner chooses "Abaikan"
- **THEN** nothing SHALL be sent until the owner confirms in the list that opens, which says that nothing is recorded

#### Scenario: Account question
- **GIVEN** a held notification that proposes an account
- **WHEN** the owner presses E
- **THEN** the proposed account SHALL be confirmed with the question's id

#### Scenario: Request refused
- **WHEN** the phone answered first and the server refuses the web's answer
- **THEN** the item SHALL keep its place until the refreshed queue drops it, and the reason SHALL be shown as text

#### Scenario: Phone sheet
- **WHEN** the owner opens a held notification at 390 px
- **THEN** it SHALL open in the item sheet with 44 px targets and no horizontal scrolling
