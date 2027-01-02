# salary-cycles Specification

## Purpose
Use confirmed actual salary receipts to define navigable financial cycles.

## Requirements

### Requirement: Confirm salary sources and receipts
The system SHALL let the owner identify a salary source and confirm or correct qualifying salary income without creating an additional transaction.

#### Scenario: Bonus or refund
- **WHEN** incoming income is a bonus, refund or otherwise ambiguous
- **THEN** it SHALL NOT automatically create a salary cycle merely because it is large or from a similar source

#### Scenario: Explicit salary from confirmed source
- **WHEN** an eligible recorded income matches the confirmed source and explicitly says `gaji` or `salary` without a bonus or refund indicator
- **THEN** the system SHALL automatically confirm it as a salary receipt without creating another ledger transaction

#### Scenario: Unclear purpose from confirmed employer
- **WHEN** a payment from the confirmed employer cannot be distinguished as salary or bonus
- **THEN** the system SHALL ask the owner to confirm its purpose before it creates a cycle boundary

#### Scenario: Correct a candidate
- **WHEN** the owner changes the classification or date of a salary receipt
- **THEN** affected cycle boundaries and reports SHALL be recomputed without duplicating or deleting ledger entries

### Requirement: Observed salary cycle boundaries
The system SHALL begin a cycle at a qualifying confirmed salary receipt and close it at the next confirmed receipt.

#### Scenario: Payday is late
- **WHEN** no next salary receipt has been confirmed
- **THEN** the active cycle SHALL remain open and its future end SHALL be unknown

#### Scenario: Missing historical salary
- **WHEN** a period has no confirmed salary boundary
- **THEN** the system SHALL disclose the gap and offer calendar-period reporting instead of inventing a fixed payday

#### Scenario: Multiple salary candidates
- **WHEN** multiple candidate receipts might represent the same payday
- **THEN** the system SHALL request review and avoid creating duplicate boundaries

### Requirement: Expected Next Salary Date
The system SHALL estimate the next salary date only from the owner's last three confirmed receipts of the confirmed source when they are 26 to 35 days apart and their local days of the month differ by at most 3. The estimate SHALL be the most recent receipt's day in the following month, clamped to that month's length.

#### Scenario: Regular receipts
- **GIVEN** confirmed receipts on 25 August, 25 September and 24 October
- **WHEN** the expected next salary date is computed on 2 November
- **THEN** it SHALL be 24 November with basis `regular_receipts`, naming the three receipts

#### Scenario: Too few receipts
- **GIVEN** only two confirmed receipts
- **WHEN** the expected next salary date is computed
- **THEN** it SHALL be unknown with reason `too_few_receipts`

#### Scenario: Irregular receipts
- **GIVEN** confirmed receipts on 25 August, 10 September and 24 October
- **WHEN** the expected next salary date is computed
- **THEN** it SHALL be unknown with reason `irregular_receipts`

#### Scenario: Expected date has passed
- **GIVEN** an expected date of 24 November and no new confirmed receipt on 26 November
- **WHEN** the estimate is requested
- **THEN** it SHALL report status `overdue` with the expected date, and SHALL NOT move the estimate forward on its own

### Requirement: Expected Date Is Never a Boundary
The expected next salary date SHALL be an estimate for planning only. It SHALL NOT close, shorten or extend a salary cycle, SHALL NOT change any report window, and SHALL NOT be stored as a receipt or boundary.

#### Scenario: Reports keep observed boundaries
- **GIVEN** an expected date of 24 November and an open cycle since 24 October
- **WHEN** the owner opens Analisis or Laporan for the current cycle on 30 November
- **THEN** the cycle SHALL still be open and run to now, and no report SHALL end on 23 November

### Requirement: Known Salary Is Recorded Without a Question
An arrival with an explicit salary marker SHALL be recorded in the category and with the name of the latest confirmed salary receipt, without a question, when at least two confirmed receipts of the owner's salary source share its bank, account and text signature, its amount is within 10% of the latest of them, and at least 20 days have passed since the latest recorded salary, confirmed or not. Every other arrival with that marker SHALL be asked about.

#### Scenario: The monthly salary
- **GIVEN** two confirmed receipts of Rp 6.000.000 on "Bank Contoh" and a confirmed source
- **WHEN** the same notification arrives 30 days later with Rp 6.050.000
- **THEN** it SHALL be recorded as salary without a question, one receipt SHALL be confirmed, and the new cycle SHALL start on its date

#### Scenario: An allowance with another amount
- **WHEN** the same wording arrives with Rp 3.500.000
- **THEN** it SHALL be asked about, the question SHALL say the amount differs from the usual salary, and no cycle SHALL start

#### Scenario: An allowance of the same amount
- **WHEN** the same wording and amount arrive 9 days after the latest receipt
- **THEN** it SHALL be asked about, the question SHALL say this period's salary is already recorded and on which date, and no cycle SHALL start

#### Scenario: Two arrivals in a row
- **WHEN** the salary and an allowance of the same amount arrive within one minute
- **THEN** the first SHALL be recorded and the second SHALL be asked about

#### Scenario: A large raise
- **WHEN** the salary arrives with Rp 7.200.000 and the owner answers that it is salary
- **THEN** the receipt SHALL be confirmed, and the next arrival of Rp 7.200.000 at least 20 days later SHALL be recorded without a question

#### Scenario: Not enough history
- **WHEN** only one receipt is confirmed, or the salary source is not configured
- **THEN** the arrival SHALL be asked about as before

#### Scenario: Switched off
- **WHEN** automatic recording from habits is turned off
- **THEN** the salary SHALL be asked about

### Requirement: Contradicted Arrivals Are No Salary
Automatic detection SHALL NOT confirm an arrival that differs from the monthly salary until the owner answers it. A receipt of an automatically recorded salary SHALL NOT count once the owner moves the row to another category.

#### Scenario: An unanswered allowance under the source's wording
- **GIVEN** the salary source is the bank's own wording
- **WHEN** an allowance with that wording is asked about and not answered
- **THEN** no receipt SHALL be confirmed for it, and the next monthly salary SHALL be recorded without a question

#### Scenario: Corrected afterwards
- **WHEN** the owner changes the category of an automatically recorded salary
- **THEN** its receipt and cycle boundary SHALL follow the change, and no transaction SHALL be added or removed
