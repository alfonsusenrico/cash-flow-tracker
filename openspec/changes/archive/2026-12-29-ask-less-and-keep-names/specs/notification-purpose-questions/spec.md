## MODIFIED Requirements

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

## ADDED Requirements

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
