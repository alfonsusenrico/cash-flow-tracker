# Spec Delta: history-suggestions

## ADDED Requirements

### Requirement: Preventing Redaction Markers In History Suggestions
When a history-suggestion batch sends `[SELF]`-redacted row names or merchants to the external model, the backend SHALL locally restore matched owner-alias spans from each source row before saving proposed descriptions or merchants, and SHALL fall back to the source row's existing `name` or `merchant` whenever a literal `[SELF]` or `[UNTRUSTED_MARKER]` cannot be restored unambiguously.

#### Scenario: History suggestion echoes redacted owner domain
- **GIVEN** an eligible row whose `name` is `"Renew domain rakapurnama.example"` for an owner with alias `"rakapurnama"`
- **WHEN** the model receives `"[SELF]"` and proposes description `"Perpanjang domain [SELF].example"`
- **THEN** the stored suggestion proposes `"Perpanjang domain rakapurnama.example"` and contains no literal `"[SELF]"`.
