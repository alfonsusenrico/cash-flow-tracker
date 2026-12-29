# Spec Delta: web-api-key-management

## ADDED Requirements

### Requirement: Manual Key Rotation Requires a Browser Session
`POST /api/auth/api-key/reset` and its aliases SHALL accept only a browser session. A request carrying an `Authorization` header SHALL be refused, with or without a session cookie, and SHALL leave every existing key unchanged.

#### Scenario: A phone key cannot mint a manual key
- **WHEN** a request with only a paired phone's Bearer key asks for a new manual key
- **THEN** the response SHALL be 403 `session_required`, and no key SHALL be created, replaced or returned

#### Scenario: A manual key cannot rotate itself
- **WHEN** a request with the current manual key asks for a new one, with or without a session cookie
- **THEN** the response SHALL be 403, and the current manual key SHALL keep working

#### Scenario: The signed-in owner rotates the key
- **WHEN** the owner rotates the key from web Settings
- **THEN** the new key SHALL be returned once and the previous manual key SHALL stop working
