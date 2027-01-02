# notification-purpose-questions Specification

## Purpose
Ask the owner "Apa ini?" for every recorded payment or income whose notification names no merchant or
sender, offer ranked one-tap suggestions, accept a suggestion or short text from the companion or the web,
and turn the answer into the row's classification and a labelled example.

## Requirements

### Requirement: Purpose Question for Merchant-Less Notifications
When a notification is recorded as a single unpaired expense or income with a signature key, the system SHALL attach an open purpose question (new `question_id`, transaction id, a prompt in the account's language naming amount and account, up to five suggestions, free text allowed) and flag the row `needs_review` with the reason `purpose_question`. Named merchants whose record is not flagged, self or owned-account transfers, movements, memory hits, payments recorded from a habit (habit-learning) and a known salary (salary-cycles) SHALL NOT get one. An arrival whose source is learned or asked (movement-pairing) SHALL get the source question instead, or none when it completes itself.

#### Scenario: myBCA category-only payment
- **WHEN** "You spent IDR 187,500.00 at Groceries." is recorded
- **THEN** the event SHALL have an open purpose question whose prompt starts with "Apa ini?" and names Rp187.500.

#### Scenario: myBCA payment for an English account
- **WHEN** the same notification is recorded for an English account
- **THEN** the prompt SHALL start with "What was this for?", name Rp187.500, and carry its code and parameters.

#### Scenario: Masked incoming transfer after the sender flow
- **GIVEN** the owner named the masked sender earlier
- **WHEN** a transfer from that mask is recorded as income
- **THEN** a purpose question SHALL be attached.

#### Scenario: Named merchant
- **WHEN** "You've paid Rp125.000 to Kedai Awan" is recorded without a doubt about its category
- **THEN** no purpose question SHALL be attached.

#### Scenario: Leg paired as movement
- **WHEN** a merchant-less leg is paired automatically with its counterpart
- **THEN** no purpose question SHALL remain open on either event.

#### Scenario: Recorded from a habit
- **GIVEN** three agreeing owner answers for Groceries payments of about Rp 12.000 on BCA Harian
- **WHEN** another Rp 12.000 Groceries payment on BCA Harian is recorded
- **THEN** no purpose question SHALL be attached and the row SHALL NOT be flagged `needs_review`.

#### Scenario: Arrival with a learned source
- **GIVEN** two cash deposits on "Bank Contoh" that the owner completed from "Dompet Contoh"
- **WHEN** another one arrives and completes itself
- **THEN** no purpose question SHALL be attached

#### Scenario: Known salary
- **GIVEN** a confirmed salary source and two confirmed receipts of Rp 6.000.000
- **WHEN** the next monthly salary of Rp 6.000.000 is recorded
- **THEN** no purpose question SHALL be attached and the row SHALL NOT be flagged `needs_review`

### Requirement: Ranked Purpose Suggestions
After a habit guess (habit-learning), suggestions SHALL rank the owner's other feedback of the same direction with an active category by signature, account, amount band, local hour and weekday, as scored in the design, summing identical classifications. Then the current classification SHALL follow when it has a category, and incoming transfers SHALL include a "Patungan & Ganti Uang" suggestion when the owner has that category. At most five suggestions SHALL be offered.

#### Scenario: Time and amount ranking
- **GIVEN** owner answers "makan kafe senja" twice in "Jajan & Nongkrong" on Wednesday evenings around Rp200.000 and "beli roti bakar" three times in "Makanan & Minuman" on Monday mornings around Rp30.000, all for the same signature
- **WHEN** a Rp187.500 payment with that signature is recorded on a Wednesday at 19:00
- **THEN** the first suggestion SHALL be the habit's guess "Sepertinya Jajan & Nongkrong?" with notes "makan kafe senja", followed by "beli roti bakar".

#### Scenario: Repayment suggestion for incoming transfer
- **WHEN** a masked incoming transfer gets a question and the owner has "Patungan & Ganti Uang"
- **THEN** one suggestion SHALL use that category.

#### Scenario: No history
- **WHEN** the owner has no feedback yet
- **THEN** the suggestions SHALL contain only the current classification and, for incoming transfers, the repayment suggestion.

### Requirement: Answer a Purpose Question
`POST /api/ingest/notifications/{event_id}/answer-purpose` SHALL take `question_id`, `reply_id` and one of `suggestion_id` or `text`. A suggestion's values, or the owner's text with a normaliser's category and pillar, SHALL be applied with `classified_by = owner` and `review_status = reviewed`, closing the question and writing feedback and memory. If normalising fails, the text SHALL become the notes and the row SHALL stay `needs_review`. It SHALL be owner-scoped and idempotent on `reply_id`.

#### Scenario: Answer with a suggestion
- **WHEN** the owner answers with the suggestion "makan kafe senja" in "Makanan & Minuman"
- **THEN** the row SHALL have those notes and that category, `review_status = reviewed`, `classified_by = owner`, and the question SHALL be closed.

#### Scenario: Answer with text
- **WHEN** the owner answers "sewa lapangan arena futsal" and the normaliser returns merchant "Arena Futsal", description "Sewa lapangan Arena Futsal", category "Olahraga" and pillar culture
- **THEN** the name SHALL be "sewa lapangan arena futsal", the merchant, category and pillar SHALL be the returned ones, and the row SHALL be reviewed.

#### Scenario: Normaliser fails
- **WHEN** the owner answers with text and the provider fails
- **THEN** the notes SHALL be the owner's text, the category SHALL be unchanged and the row SHALL be `needs_review`.

#### Scenario: Replay
- **WHEN** the same `reply_id` is sent again with the same answer
- **THEN** the response SHALL be the current result, `undo_token` SHALL be `null`, and nothing SHALL change.

#### Scenario: Conflicting replay
- **WHEN** the same `reply_id` is sent with a different answer
- **THEN** the response SHALL be 409 `purpose_answer_conflict`.

#### Scenario: Stale question
- **WHEN** the `question_id` is not the event's open purpose question
- **THEN** the response SHALL be 409 `stale_question`.

#### Scenario: Other owner's event
- **WHEN** another owner sends an answer for the event
- **THEN** the response SHALL be 404.

#### Scenario: Invalid body
- **WHEN** both or neither of `suggestion_id` and `text` are sent, or the suggestion id is unknown
- **THEN** the response SHALL be 422.

#### Scenario: Undo token
- **WHEN** an answer is applied, also one that leaves the row `needs_review`
- **THEN** the response SHALL carry its existing fields plus a non-null `undo_token` and `expires_at`

#### Scenario: Replay of an undone answer
- **GIVEN** an answer that the owner undid
- **WHEN** the same `reply_id` is sent again with the same answer
- **THEN** the response SHALL be 409 `purpose_answer_undone`, nothing SHALL be reapplied, and the reopened question SHALL accept an answer with a new `reply_id`

### Requirement: Owner Edit Closes the Question
When the owner corrects a row's classification through the ledger while its purpose question is open, the question SHALL close and the correction SHALL be recorded as feedback.

#### Scenario: Ledger edit before answering
- **WHEN** the owner changes the notes of a row with an open purpose question
- **THEN** the event SHALL have no open question.

### Requirement: Companion Version Gating
A notification result SHALL include `review_status` and an open purpose `question` only when the event's companion version is 1.8.0 or later. Older companions SHALL see the recorded result without these fields.

#### Scenario: Companion 1.8.0
- **WHEN** a 1.8.0 companion reads the result of an event with an open question
- **THEN** the result SHALL include `review_status = needs_review` and the question.

#### Scenario: Companion 1.7.0
- **WHEN** a 1.7.0 companion reads the same result
- **THEN** the result SHALL have neither field.

### Requirement: Open Questions for the Web
`GET /api/ingest/purpose-questions` SHALL list the owner's open purpose questions, newest first, each with its event id, question and a summary of the transaction, excluding questions whose transaction was deleted or became a movement leg. It SHALL not depend on the companion version.

#### Scenario: Listing
- **GIVEN** two open questions and one answered question
- **WHEN** the owner lists purpose questions
- **THEN** exactly the two open questions SHALL be returned, and none of another owner's.

### Requirement: Purpose Answer Undo
An applied purpose answer SHALL return an undo token under the review-undo contract. Undoing it SHALL restore the row and reopen the question as they were before the answer, and the undone answer SHALL NOT count as a learned example.

#### Scenario: Undone answer reopens the question
- **GIVEN** the owner answered the "Apa ini?" question of a Rp 45.000 QRIS payment with "makan kafe senja" in "Makanan & Minuman"
- **WHEN** the owner sends the answer's `undo_token` to `POST /api/review/undo` within 10 minutes
- **THEN** the row's notes, category, pillar, `review_status` and classifier SHALL be as before the answer, the event's purpose question SHALL be open again with its `question_id`, and an answer with a new `reply_id` SHALL be accepted

#### Scenario: Undone answer is not evidence
- **GIVEN** an answer that the owner undid
- **WHEN** suggestions are ranked for the next purpose question of the same merchant
- **THEN** the order SHALL be the same as before the answer was given

### Requirement: Transfer Answers Ask for the Other Side
An answer whose category is an internal-movement category SHALL try to link the answered row as a movement at once, by the pairing rules. Without a unique counterpart the row SHALL stay `needs_review` with the reason `awaiting_counterpart`, so Tinjau keeps asking for its other side. The question SHALL be closed either way.

#### Scenario: Answer names a transfer without a counterpart
- **GIVEN** a Jago income of Rp 500.000 on Kantong Utama with an open purpose question and no unlinked expense of Rp 500.000 within the pairing window
- **WHEN** the owner answers with the suggestion in "Internal Movement"
- **THEN** the question SHALL be closed, the row SHALL be in "Internal Movement" with `classified_by = owner`, `review_status = needs_review` and the reason `awaiting_counterpart`, and Tinjau SHALL list it under `awaiting`

#### Scenario: Answer names a transfer with one counterpart
- **GIVEN** an unlinked BCA expense of Rp 500.000 30 seconds earlier that is the row's only compatible counterpart
- **WHEN** the owner answers the Jago income's question in "Internal Movement"
- **THEN** both rows SHALL be linked as one movement, and the answer's undo SHALL also undo the link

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

### Requirement: Restoring Redacted Owner Aliases On Purpose Normalisation
The backend SHALL keep sending `[SELF]`-redacted text to the purpose normaliser and SHALL restore locally captured owner-alias spans in the validated `merchant` before writing `transactions` and `merchant_memory`. Literal `[SELF]` or `[UNTRUSTED_MARKER]` tokens SHALL NOT be persisted; an unmapped token SHALL leave `merchant` null. The `name` is the owner's typed text and never comes from the normaliser.

#### Scenario: Purpose answer naming owner domain restores original text
- **GIVEN** an owner with alias `"rakapurnama"`
- **WHEN** the owner answers a purpose question with `"renew domain rakapurnama.example"` and the normaliser receives `"renew domain [SELF].example"` and returns description `"Renew domain [SELF].example"` and merchant `"[SELF].example"`
- **THEN** the outbound model payload contains `"[SELF]"` and does not contain `"rakapurnama"`
- **AND** the saved transaction `name` is `"renew domain rakapurnama.example"` and `merchant` is `"rakapurnama.example"`
- **AND** `merchant_memory` does not store `"[SELF]"`.

#### Scenario: Unmapped or hallucinated redaction token never persists
- **GIVEN** an owner purpose answer with no redacted owner spans
- **WHEN** the normaliser returns description `"Pembayaran [SELF]"` and merchant `"[SELF]"`
- **THEN** the saved `name` is the owner's typed text and `merchant` is `null`.

### Requirement: Past Names Offered Once
Each past name SHALL be offered once, with its best-ranked classification, and a neutral name SHALL NOT be offered as a past name.

#### Scenario: One name filed two ways
- **GIVEN** two answers "kopi" in one category, one answer "Kopi" in another, and answers "parkir" and "nasi goreng"
- **WHEN** a payment with that signature is asked
- **THEN** "kopi" SHALL be offered once, with the category of the two answers, and "parkir" and "nasi goreng" SHALL be offered too

### Requirement: Typed Answer Keeps the Owner's Words
A typed answer SHALL be saved as the name exactly as typed, apart from surrounding spaces. The normaliser's description SHALL NOT be used, and its merchant SHALL be saved only when the typed text contains it.

#### Scenario: Merchant the owner did not type
- **WHEN** the owner answers "beli kopi" and the normaliser returns merchant "Kedai Awan" with a category
- **THEN** the name SHALL be "beli kopi", the merchant SHALL be empty and the category SHALL be applied
