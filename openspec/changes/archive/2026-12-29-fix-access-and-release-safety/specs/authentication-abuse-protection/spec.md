# Spec Delta: authentication-abuse-protection

## ADDED Requirements

### Requirement: Client Address Behind Trusted Proxies
Per-client limits for login, registration and pairing SHALL count the visitor. `X-Forwarded-For` SHALL be used only when the socket peer is in `TRUSTED_PROXY_CIDRS`, and the client SHALL be its right-most address outside those ranges. When the header is missing, malformed before that address, or holds only trusted addresses, the socket peer SHALL be counted. IPv6 clients SHALL be grouped by /64.

#### Scenario: One visitor does not exhaust another's limit
- **GIVEN** two visitors reaching the application through the same proxy
- **WHEN** the first exceeds the login limit
- **THEN** the first SHALL receive 429, and the second SHALL still be able to sign in

#### Scenario: Forged left-hand entry
- **WHEN** a visitor sends its own `X-Forwarded-For` value, valid or malformed, and the proxies append the real address
- **THEN** the real address SHALL be counted

#### Scenario: Header from an untrusted peer
- **WHEN** a peer outside the trusted ranges sends `X-Forwarded-For`
- **THEN** the header SHALL be ignored, and the peer's own address SHALL be counted

#### Scenario: IPv6 visitor changes address
- **WHEN** a visitor uses several addresses of one /64
- **THEN** all of them SHALL count against one limit

### Requirement: Invalid Trusted Proxy Setting Fails Safely
When `TRUSTED_PROXY_CIDRS` holds any entry that is not a valid network, the application SHALL start, SHALL trust no proxy, and SHALL log a warning that names the setting. Limits SHALL then count the socket peer.

#### Scenario: One mistyped network
- **WHEN** the setting holds a valid network and a mistyped one
- **THEN** no `X-Forwarded-For` value SHALL be used, and the startup log SHALL name `TRUSTED_PROXY_CIDRS`
