## ADDED Requirements

### Requirement: Set-Aside Pocket of a Credit Account
A credit account SHALL accept an optional set-aside pocket: the owner's own active liquid account without pockets, used by no other credit account. Without one, no purchase question SHALL be asked.

#### Scenario: Choosing the pocket
- **WHEN** the owner sets "Tagihan Contoh" as the set-aside pocket of "Paylater Contoh"
- **THEN** the account SHALL show it, and later captured moves into that pocket SHALL be checked

#### Scenario: Invalid pocket
- **WHEN** the chosen account is another owner's, archived, an investment, a credit account, an account with pockets, or already used by another credit account
- **THEN** the response SHALL be 404 for another owner's account and 422 otherwise, and nothing SHALL change

### Requirement: Typed Purchases Explain Set-Aside Money
A captured move into the set-aside pocket SHALL first be matched with unmatched purchases on the credit account from 7 days before to 2 days after it. One purchase, or the only combination of two or three, that equals the amount exactly SHALL be linked without a question and without changing any transaction.

#### Scenario: Purchase typed before the move
- **GIVEN** a purchase of Rp 48.000 typed an hour earlier on "Paylater Contoh"
- **WHEN** a move of Rp 48.000 into "Tagihan Contoh" is captured
- **THEN** they SHALL be linked and no question SHALL open

#### Scenario: One move for two purchases
- **GIVEN** unmatched purchases of Rp 30.000 and Rp 45.000
- **WHEN** a move of Rp 75.000 is captured
- **THEN** both SHALL be linked to it and no question SHALL open

#### Scenario: Two possible purchases
- **GIVEN** two unmatched purchases of Rp 48.000
- **WHEN** a move of Rp 48.000 is captured
- **THEN** a question SHALL open with both as suggestions

#### Scenario: One exact purchase and a combination
- **GIVEN** unmatched purchases of Rp 50.000, Rp 20.000 and Rp 30.000
- **WHEN** a move of Rp 50.000 is captured
- **THEN** only the Rp 50.000 purchase SHALL be linked

#### Scenario: Purchase typed after the move
- **GIVEN** an open question for Rp 48.000
- **WHEN** the owner types a Rp 48.000 purchase on "Paylater Contoh" in Catat
- **THEN** the question SHALL close and no second purchase SHALL be created

#### Scenario: Correcting or deleting a linked purchase
- **WHEN** the owner changes the amount of an automatically linked purchase, or deletes any linked purchase
- **THEN** the move SHALL be matched again, and a question SHALL open when nothing explains it

#### Scenario: Separating a wrong match
- **WHEN** the owner chooses "Bukan untuk belanja ini" on a linked purchase
- **THEN** both transactions SHALL stay unchanged, the question SHALL open again, and the app SHALL NOT link that move by itself again

### Requirement: Purchase Question for Set-Aside Money
When typed purchases do not explain a captured move, the system SHALL ask what was bought, naming the remaining amount and the credit account, with up to three suggestions, free text and "Bukan belanja". It SHALL NOT record a purchase before an answer.

#### Scenario: Nothing explains the move
- **WHEN** a move of Rp 48.000 into "Tagihan Contoh" is captured and no purchase matches
- **THEN** one `set_aside_purchase` question SHALL be open for Rp 48.000 and no purchase SHALL exist

#### Scenario: Nearly the same amount
- **GIVEN** an unmatched purchase "Kopi Contoh" of Rp 48.056
- **WHEN** a move of Rp 48.000 is captured
- **THEN** "Kopi Contoh" SHALL be the first suggestion, and choosing it SHALL link it without creating or changing a transaction

#### Scenario: Moves that are never asked about
- **WHEN** money leaves the set-aside pocket, or a move into it is typed by hand
- **THEN** no question SHALL open

#### Scenario: Setting or account removed
- **WHEN** the pocket, its main account or the credit account is archived, or the setting is cleared
- **THEN** open questions for it SHALL close and no new one SHALL open

#### Scenario: Counted once
- **WHEN** a purchase question is open
- **THEN** it SHALL count once in Tinjau's number and appear once in the list filtered on waiting rows

#### Scenario: Older companion
- **WHEN** a companion older than 2.5.0 reads the move's result
- **THEN** the result SHALL be the recorded move without the question, and the web SHALL list the question

### Requirement: Answering a Purchase Question
An answer SHALL record one expense on the credit account with the move's time unless the text names a day. An answer without an amount SHALL use the remaining amount. A smaller amount SHALL be recorded and keep the question open for the rest. Repeating an answer SHALL create nothing.

#### Scenario: A few words
- **WHEN** the owner answers "bensin" to a question for Rp 48.000
- **THEN** a Rp 48.000 expense named from the owner's words SHALL be recorded on "Paylater Contoh" with the category and pillar Catat would give it

#### Scenario: Part of the amount
- **WHEN** the owner answers "bensin 30rb" to a question for Rp 75.000
- **THEN** a Rp 30.000 purchase SHALL be recorded and the question SHALL stay open for Rp 45.000

#### Scenario: More than the remaining amount
- **WHEN** the answer names Rp 90.000 and Rp 75.000 remains
- **THEN** the response SHALL be 422 with a readable message and nothing SHALL be recorded

#### Scenario: Rounded transfer
- **WHEN** the answer names Rp 48.056 for a move of Rp 48.000, or leaves Rp 1.000 or less unexplained
- **THEN** the named amount SHALL be recorded and the question SHALL close

#### Scenario: Answer without a purchase, or with several
- **WHEN** the answer is only an amount, or names two amounts
- **THEN** the response SHALL be 422 with a readable message and nothing SHALL be recorded

#### Scenario: Suggestion that changed meanwhile
- **WHEN** the owner chooses a suggestion that the server no longer offers
- **THEN** the response SHALL be 422 and nothing SHALL be recorded

#### Scenario: Not a purchase
- **WHEN** the owner answers "Bukan belanja"
- **THEN** the question SHALL close for that move, no transaction SHALL be created, and later moves SHALL still be asked about

#### Scenario: Model unavailable
- **WHEN** the owner answers with text while the model cannot be reached
- **THEN** the purchase SHALL be recorded with the owner's words and wait in Tinjau for a category

#### Scenario: Undo
- **WHEN** the owner undoes the answer within 10 minutes
- **THEN** the purchase SHALL be removed and the question SHALL be open again with its earlier remaining amount

#### Scenario: Another owner
- **WHEN** an answer names another owner's question
- **THEN** the response SHALL be 404 and nothing SHALL change
