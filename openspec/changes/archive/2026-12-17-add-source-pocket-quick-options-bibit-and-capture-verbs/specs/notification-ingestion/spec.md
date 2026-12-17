## ADDED Requirements

### Requirement: Source-Pocket Confirmation Quick Options
When a Bank Jago notification enters `needs_confirmation` with a `source_pocket` question, the backend SHALL include up to two bounded `quick_options` (`id` and sanitized `label`) selected strictly from the event's current eligible source accounts, ordered with any suggested account first and excluding any target account (`excluded_account_id`).

#### Scenario: Unnamed Jago transfer includes up to two quick options
- **WHEN** an unnamed Jago outbound transfer enters `needs_confirmation` for an owner with registered Jago pockets `Main Pocket`, `Dana Darurat`, and `Bayar Kredit`
- **THEN** the `source_pocket` confirmation payload SHALL include `quick_options` containing at most 2 eligible pockets with valid UUID `id` and sanitized `label`
- **AND** any `suggested_account_id` SHALL appear first in `quick_options`
- **AND** `GET /api/ingest/notifications/{event_id}/source-pockets` SHALL continue returning the complete list of eligible pockets

#### Scenario: Quick option never includes excluded target account
- **WHEN** a model-read unnamed Jago move into `Dana Darurat` enters `needs_confirmation` with `excluded_account_id` set to `Dana Darurat`
- **THEN** `quick_options` SHALL NOT include `Dana Darurat`
- **AND** every item in `quick_options` SHALL belong to the owner's active eligible source accounts

#### Scenario: Submitting a quick option after pocket archival is rejected
- **WHEN** the owner taps a `quick_options` pocket that has been archived since the question was issued
- **THEN** the source-pocket confirmation endpoint SHALL reject the reply with a 409 conflict
- **AND** no transaction or fallback debit to the main pocket SHALL be written

### Requirement: Safe Bibit Notification Capture
The backend SHALL accept authenticated ingestion from Bibit (`com.bibit.bibitid`, institution `bibit`). Unsettled or promotional Bibit alerts SHALL be ignored as `promotional_or_market`, while settled Bibit notifications carrying a single IDR amount SHALL be routed to `needs_review` with error code `bibit_topup_review_required` and SHALL NOT be recorded automatically as ordinary spending expenses.

#### Scenario: Settled Bibit auto-topup notification enters review safely
- **WHEN** an authenticated companion ingests a `com.bibit.bibitid` notification stating `"Pembelian Reksa Dana Pasar Uang Rp500.000 berhasil"`
- **THEN** the event SHALL be stored with institution `bibit`, `processing_state = needs_review`, and `error_code = bibit_topup_review_required`
- **AND** no expense transaction or liquid balance deduction SHALL be written automatically

#### Scenario: Promotional or unsettled Bibit notification is ignored
- **WHEN** an authenticated companion ingests a `com.bibit.bibitid` notification stating `"Promo cashback reksa dana hingga Rp50.000"` or `"NAV pasar uang naik 2% bulan ini"`
- **THEN** the event SHALL be marked `ignored` (`promotional_or_market` or `no_amount`)
- **AND** no review queue item or transaction SHALL be created
