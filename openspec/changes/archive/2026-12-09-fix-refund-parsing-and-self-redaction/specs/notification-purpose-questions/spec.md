# Spec Delta: notification-purpose-questions

## ADDED Requirements

### Requirement: Restoring Redacted Owner Aliases On Purpose Normalisation
The backend SHALL keep sending `[SELF]`-redacted text to the purpose normaliser and SHALL restore locally captured owner-alias spans in validated `name` and `merchant` before writing `transactions` and `merchant_memory`. Literal `[SELF]` or `[UNTRUSTED_MARKER]` tokens SHALL NOT be persisted; unmapped tokens SHALL fall back to the owner's raw text for `name` and `null` for `merchant`.

#### Scenario: Purpose answer naming owner domain restores original text
- **GIVEN** an owner with alias `"rakapurnama"`
- **WHEN** the owner answers a purpose question with `"renew domain rakapurnama.example"` and the normaliser receives `"renew domain [SELF].example"` and returns description `"Renew domain [SELF].example"` and merchant `"[SELF].example"`
- **THEN** the outbound model payload contains `"[SELF]"` and does not contain `"rakapurnama"`
- **AND** the saved transaction `name` is `"Renew domain rakapurnama.example"` and `merchant` is `"rakapurnama.example"`
- **AND** `merchant_memory` does not store `"[SELF]"`.

#### Scenario: Unmapped or hallucinated redaction token never persists
- **GIVEN** an owner purpose answer with no redacted owner spans
- **WHEN** the normaliser returns description `"Pembayaran [SELF]"` and merchant `"[SELF]"`
- **THEN** the backend falls back to the owner's original typed text for `name` and `null` for `merchant` instead of saving `"[SELF]"`.
