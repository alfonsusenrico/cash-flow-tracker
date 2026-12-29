# Spec Delta: internal-movement-api

## ADDED Requirements

### Requirement: Repeated Movements Return the Original Movement
`POST /api/movements` SHALL accept an optional `idempotency_key` of up to 64 characters. Repeating the same request with the same key SHALL return the original movement with `idempotent: true` and record nothing, for a key of any accepted length. The same key with a different request SHALL be refused with HTTP 409 `idempotency_mismatch`.

#### Scenario: Longest accepted key repeated
- **GIVEN** a movement recorded with a 64-character key
- **WHEN** the same request is repeated
- **THEN** the server returns HTTP 200 with the original `movement_id` and one movement exists

#### Scenario: Keys that differ only at the end
- **WHEN** two different movements use 64-character keys that differ only in the last character
- **THEN** both SHALL be recorded

#### Scenario: Movement key reused for another amount
- **WHEN** a key is reused with a different amount
- **THEN** the server returns HTTP 409 with `idempotency_mismatch` and records nothing
