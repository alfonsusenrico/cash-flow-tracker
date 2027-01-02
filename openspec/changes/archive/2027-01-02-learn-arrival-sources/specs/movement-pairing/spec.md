## ADDED Requirements

### Requirement: Arrival Sources Are Learned From Completed Moves
For an arrival reported by a notification, the system SHALL learn its source from the owner's latest 10 completed moves with the same bank, receiving account and text signature. A source the owner changed after automatic completion SHALL weigh 2, and an automatic move they took apart SHALL weigh 2 as not their own money. An automatic move they left alone SHALL NOT count. A move whose other side had its own notification SHALL count as reported by its own app.

#### Scenario: Cash deposits
- **GIVEN** two cash deposits on "Bank Contoh" that the owner completed from "Dompet Contoh"
- **WHEN** a third deposit with the same signature arrives
- **THEN** its learned source SHALL be "Dompet Contoh" with 2 of 2 agreeing

#### Scenario: Another kind of arrival
- **WHEN** an arrival has a different signature or receiving account
- **THEN** those two choices SHALL NOT count for it

### Requirement: Learned Arrivals Complete Themselves
When (agreeing weight + 1) ÷ (total weight + 2) is at least 0.75, the learned source is active and holds the amount, and no unlinked other side of that amount waits on a different account, the arrival SHALL be completed as a move from it, without a question, with its basis stored and shown. Otherwise it SHALL NOT be completed automatically.

#### Scenario: Strong agreement
- **GIVEN** two agreeing choices for "Dompet Contoh", which holds Rp 900.000
- **WHEN** a deposit of Rp 500.000 arrives
- **THEN** one move from "Dompet Contoh" SHALL be recorded, no question SHALL open, and the move SHALL say it follows 2 of 2 earlier choices

#### Scenario: Not enough money in the source
- **GIVEN** the same choices and Rp 200.000 in "Dompet Contoh"
- **WHEN** a deposit of Rp 500.000 arrives
- **THEN** the arrival SHALL be asked about and no other side SHALL be created

#### Scenario: The other side is already there
- **GIVEN** the owner typed the other side on "Dompet Contoh" before the notification arrived
- **WHEN** the deposit arrives
- **THEN** the two SHALL be linked and no third row SHALL be created

#### Scenario: The other side is typed on a different account
- **GIVEN** the owner typed an other side of Rp 500.000 on "GoPay", while earlier deposits came from "Dompet Contoh"
- **WHEN** the deposit of Rp 500.000 arrives
- **THEN** it SHALL be asked about, offering both accounts

#### Scenario: Automatic moves do not teach themselves
- **GIVEN** two choices for "Dompet Contoh" and five moves completed automatically from it
- **WHEN** the next deposit completes itself
- **THEN** its basis SHALL be 2 of 2 earlier choices

#### Scenario: The other app reports later
- **WHEN** the source's own notification arrives after automatic completion
- **THEN** it SHALL confirm the move and create no row

#### Scenario: Arrivals that normally pair
- **GIVEN** earlier top-ups of this kind were paired with the sending bank's own notification
- **WHEN** the next one arrives before the bank's notification
- **THEN** it SHALL wait for that notification, without a question or automatic completion

#### Scenario: Switched off
- **WHEN** learned pocket recording is turned off
- **THEN** the arrival SHALL be asked about with the learned source first

### Requirement: Arrival Source Question
An arrival with earlier choices that do not complete it SHALL open a question offering up to four source accounts, the learned one first, and "Bukan dari akun saya". Choosing an account SHALL complete the move from it, and Tinjau SHALL also accept any other valid account. An arrival without earlier choices SHALL keep today's behaviour.

#### Scenario: Mixed sources
- **GIVEN** six earlier arrivals from "Kantong Utama" and two from "Kantong Makan"
- **WHEN** the next one arrives
- **THEN** the question SHALL offer "Kantong Utama" first and "Kantong Makan" second, with free text off

#### Scenario: One tap
- **WHEN** the owner chooses "Kantong Makan"
- **THEN** the move SHALL be completed from it, the question SHALL close, and undo within 10 minutes SHALL restore both

#### Scenario: Not the owner's own money
- **WHEN** the owner answers "Bukan dari akun saya" for a cash deposit
- **THEN** no move SHALL be created and the ordinary purpose question SHALL open

#### Scenario: The account changed meanwhile
- **WHEN** the chosen account was archived after the question opened
- **THEN** the answer SHALL be refused with a readable message, nothing SHALL change, and Tinjau SHALL still offer every valid account
