## ADDED Requirements

### Requirement: Unnamed Movements Are Named by Destination
A movement recorded or edited through `/api/movements` without a name SHALL be named by its destination in the owner's language, "Pindah saldo ke {bank · pocket}" or "Transfer to {bank · pocket}", on both legs, as movements from notifications and typed entries are. A name the owner typed SHALL be kept. When an edit changes the destination and sends back the generated name of the old one, the name SHALL be generated again and the edit SHALL NOT count as the owner renaming the movement.

#### Scenario: Move recorded without a name
- **WHEN** `POST /api/movements` moves money into the pocket "Tabungan" of "Jago" with no name or only spaces
- **THEN** both legs SHALL be named "Pindah saldo ke Jago · Tabungan" for an Indonesian account

#### Scenario: Typed name kept
- **GIVEN** a movement named "Jatah bulanan"
- **WHEN** its destination is changed and the name is sent unchanged
- **THEN** both legs SHALL still be named "Jatah bulanan"

#### Scenario: Generated name follows a new destination
- **GIVEN** a movement named "Pindah saldo ke Jago · Tabungan" by the system
- **WHEN** its destination is changed to "BCA Harian" and the name is sent unchanged
- **THEN** both legs SHALL be named "Pindah saldo ke BCA Harian" and no owner rename SHALL be recorded

#### Scenario: Earlier unnamed moves
- **GIVEN** movements stored as "Internal Movement" before this change
- **WHEN** the database is migrated
- **THEN** both legs SHALL carry the generated name, and every other movement SHALL be unchanged
