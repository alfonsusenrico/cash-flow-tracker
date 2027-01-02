## ADDED Requirements

### Requirement: Known Salary Is Recorded Without a Question
An arrival with an explicit salary marker SHALL be recorded in the category and with the name of the latest confirmed salary receipt, without a question, when the owner has a confirmed salary source, at least two confirmed receipts share its bank, account and text signature, its amount is within 10% of the latest one, and at least 20 days have passed since it. Every other arrival with that marker SHALL be asked about.

#### Scenario: The monthly salary
- **GIVEN** two confirmed receipts of Rp 6.000.000 on "Bank Contoh" and a confirmed source
- **WHEN** the same notification arrives 30 days later with Rp 6.050.000
- **THEN** it SHALL be recorded as salary without a question, one receipt SHALL be confirmed, and the new cycle SHALL start on its date

#### Scenario: An allowance with another amount
- **WHEN** the same wording arrives with Rp 3.500.000
- **THEN** it SHALL be asked about, the question SHALL say the amount differs from the usual salary, and no cycle SHALL start

#### Scenario: An allowance of the same amount
- **WHEN** the same wording and amount arrive 9 days after the latest receipt
- **THEN** it SHALL be asked about, the question SHALL say this period's salary is already recorded, and no cycle SHALL start

#### Scenario: A large raise
- **WHEN** the salary arrives with Rp 7.200.000 and the owner answers that it is salary
- **THEN** the receipt SHALL be confirmed, and the next arrival of Rp 7.200.000 at least 20 days later SHALL be recorded without a question

#### Scenario: Not enough history
- **WHEN** only one receipt is confirmed, or the salary source is not configured
- **THEN** the arrival SHALL be asked about as before

#### Scenario: Corrected afterwards
- **WHEN** the owner changes the category of an automatically recorded salary
- **THEN** its receipt and cycle boundary SHALL follow the change, and no transaction SHALL be added or removed

#### Scenario: Switched off
- **WHEN** automatic recording from habits is turned off
- **THEN** the salary SHALL be asked about
