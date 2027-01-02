## ADDED Requirements

### Requirement: Unclear Payments Keep a Neutral Name
A recorded payment whose notification names no merchant SHALL have no merchant and a neutral name that states only what the notification says, unless the owner's settled answers name it. A name or merchant proposed by the model SHALL only be offered as an answer.

#### Scenario: The model suggests an earlier shop
- **GIVEN** the owner's last payment with this wording was "Makan di Warung Contoh"
- **WHEN** "You spent IDR 187,500.00 at Groceries." is recorded and the model proposes that name and merchant
- **THEN** the row SHALL be named "Pengeluaran Groceries" without a merchant, and "Makan di Warung Contoh" SHALL be a suggestion of its question

#### Scenario: A named shop
- **WHEN** "You've paid Rp125.000 to Kedai Awan" is recorded
- **THEN** the row SHALL be named "Kedai Awan"

#### Scenario: A settled repeated payment
- **GIVEN** the owner's agreeing answers for this wording all use the name "Langganan Contoh"
- **WHEN** it is recorded from the habit
- **THEN** the row SHALL be named "Langganan Contoh" and no question SHALL open

### Requirement: Every Flagged Payment Asks
An unpaired payment flagged with `low_confidence`, `model_flagged`, `model_fallback` or `uncertain_category` SHALL have an open question, whether or not it names a merchant, so the companion and Tinjau show the same state. Transfer doubts SHALL keep their own flow.

#### Scenario: Known shop, unsure category
- **WHEN** a payment to "Kedai Awan" is recorded with confidence 0.6
- **THEN** it SHALL be `needs_review` with a question naming "Kedai Awan" and offering categories

#### Scenario: The answer teaches the shop
- **WHEN** the owner answers that question with "Makanan & Minuman"
- **THEN** the row SHALL keep the name "Kedai Awan", and the next payment there SHALL be recorded without a question

#### Scenario: Sure of the category
- **WHEN** a payment to "Kedai Awan" is recorded with confidence 0.92
- **THEN** it SHALL NOT be flagged and no question SHALL open

#### Scenario: Answered in Tinjau
- **WHEN** the owner settles the payment in Tinjau
- **THEN** its question SHALL close on the companion too
