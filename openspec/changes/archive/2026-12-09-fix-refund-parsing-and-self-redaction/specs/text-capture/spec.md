# Spec Delta: text-capture

## ADDED Requirements

### Requirement: Restoring Redacted Owner Aliases On Capture Normalisation
The backend SHALL keep sending `[SELF]`-redacted text to the capture normaliser and SHALL locally restore matched owner-alias spans in validated `description`, `merchant`, and new tag names before storing captures. Unrestorable `[SELF]` or `[UNTRUSTED_MARKER]` tokens SHALL fall back to deterministic text for `description`, `null` for `merchant`, and drop affected tags or `item_group`.

#### Scenario: Typed capture naming owner domain restores original text
- **GIVEN** an owner with alias `"rakapurnama"`
- **WHEN** the owner submits `"renew domain rakapurnama.example 150k bca"` and the model receives `"renew domain [SELF].example 150k bca"` and returns description `"Renew domain [SELF].example"` and merchant `"[SELF].example"`
- **THEN** the outbound model payload contains `"[SELF]"` and omits `"rakapurnama"`
- **AND** the recorded transaction stores `"Renew domain rakapurnama.example"` as `name` and `"rakapurnama.example"` as `merchant`.

#### Scenario: Unrestorable marker in capture model output is stripped safely
- **WHEN** the capture normaliser returns `merchant = "[SELF]"`, new tag `"[SELF]"`, or `item_group = "[self]"` without matching redacted spans
- **THEN** the recorded capture stores no literal `"[SELF]"` in `name`, `merchant`, `tags`, or `item_group`.
