## ADDED Requirements

### Requirement: Learned Arrival Entries
`GET /api/habits` SHALL list each learned arrival source under `arrivals` with the receiving account, the bank's wording, the leading source account, agreeing and total choices, `state` (the same values as other entries) and the last choice's time. Kebiasaan SHALL show them as "Uang masuk".

#### Scenario: A learned deposit
- **GIVEN** two cash deposits on "Bank Contoh" completed from "Dompet Contoh"
- **WHEN** the owner opens Kebiasaan
- **THEN** one entry SHALL name both accounts, "2 dari 2", and that it is recorded automatically

#### Scenario: Nothing learned
- **WHEN** no arrival has an earlier choice
- **THEN** `arrivals` SHALL be empty and Kebiasaan SHALL leave the group out
