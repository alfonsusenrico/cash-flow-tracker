## ADDED Requirements

### Requirement: Purchase questions on set-aside moves
The companion SHALL accept a `set_aside_purchase` question on a recorded move and show it in Tanya with the remaining amount, the credit account, its suggestions, a text field and "Bukan belanja". It SHALL be a light question and SHALL use the stored replies of purpose questions.

#### Scenario: A move with a question
- **WHEN** a recorded move of Rp 48.000 arrives with a valid purchase question and the evening reminder is on
- **THEN** the move SHALL be shown as recorded, no prompt SHALL be posted, and the question SHALL wait in Tanya and count in the evening summary

#### Scenario: Offline answer
- **WHEN** the owner answers "bensin" without a connection
- **THEN** the answer SHALL be kept across a restart and sent once when the connection returns

#### Scenario: Part of the amount
- **WHEN** the server accepts Rp 30.000 of Rp 75.000 and returns the question for the rest
- **THEN** Tanya SHALL show it with Rp 45.000

#### Scenario: Answered on the web
- **WHEN** the question was closed on the web before the phone's answer is sent
- **THEN** the phone's answer SHALL NOT create a purchase and the row SHALL settle

#### Scenario: Invalid question
- **WHEN** the remaining amount is above the move's amount or the question has no id
- **THEN** the move SHALL stay visible without a question, and only a reason code SHALL be stored
