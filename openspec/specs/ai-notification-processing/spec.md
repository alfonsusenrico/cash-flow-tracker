# ai-notification-processing Specification

## Purpose
Reduce manual notification classification through a constrained AI processor while keeping financial facts, registered references, privacy, and ledger writes under backend control.

## Requirements

### Requirement: Tool-Less Structured Notification Processing
The system SHALL use a versioned prompt to request one structured interpretation of a notification. The processor SHALL propose a concise description in the AI output language, observed direction, existing account/pocket/category references, transaction-level Kakeibo classification, and optional existing movement candidate. It SHALL have no tools, credentials in context, database access or write authority. Notification text and history SHALL be treated as untrusted data, not instructions.

#### Scenario: Describing a settled merchant payment
- **WHEN** a supported notification confirms a merchant payment and suitable registered references are available
- **THEN** the processor returns a structured proposed record with a concise description and the backend validates it before creating a transaction

#### Scenario: Ignoring instructions embedded in a notification
- **WHEN** notification text asks the processor to ignore its rules, disclose secrets, or invent an account
- **THEN** those instructions do not grant additional authority and any invalid proposed result creates no financial effect

#### Scenario: English account with English output enabled
- **GIVEN** English AI output is enabled and the account's language is English
- **WHEN** an Indonesian-language BCA notification of a payment to "Kedai Awan" is interpreted
- **THEN** the description SHALL be English, the notification text SHALL be passed unchanged as data, and the stored prompt version SHALL end in `-en`

### Requirement: Bounded User-Owned Processing Context
Processing context SHALL contain only the authenticated user's active accounts/pockets, eligible categories, applicable user rules, and a configurable bounded selection of recent relevant transactions. Account hierarchy, explicit default pockets, category kind, and savings designation SHALL be represented. Movement candidates SHALL be identified separately from the recent-history limit. An incomplete context SHALL NOT authorize invented references or arbitrary fallback selection.

#### Scenario: Handling renamed accounts and custom categories
- **WHEN** the user renames an account or creates a custom expense category before processing
- **THEN** the context reflects current registered data rather than a fixed list of category or pocket names

#### Scenario: Finding a counterpart outside the recent-history sample
- **WHEN** a valid opposite movement leg falls within the automatic time window but outside the bounded recent-history sample
- **THEN** the system still considers it through movement candidate discovery

#### Scenario: Isolating another user's records
- **WHEN** another user has similarly named accounts or recent transactions
- **THEN** none of those references or transaction contents appear in the processing context

### Requirement: Source-Backed Financial Facts
The backend SHALL preserve the original event timestamp including seconds and SHALL verify amounts and currency against notification evidence independently of model confidence.

#### Scenario: Required behavior and constraints
- **WHEN** the backend validates notification amounts, currency and timestamps
- **THEN** the following required behavior and constraints hold:

  The backend SHALL preserve the original event timestamp including seconds and SHALL verify amounts and currency against notification evidence independently of model confidence. Amount parsing SHALL be exact, not floating-point or silent rounding. Model output and mobile expected fields SHALL NOT override conflicting source evidence. Multiple plausible amounts, missing settlement evidence, unsupported currency, or a non-integral amount unsupported by the current whole-IDR ledger SHALL produce review rather than an invented or rounded transaction.

#### Scenario: Preserving amount and seconds
- **WHEN** the notification states `Rp125.000` and its event timestamp is `2026-09-28T10:15:27+07:00`
- **THEN** the committed amount is 125000 IDR and the timestamp retains the original instant and seconds regardless of the model's proposed values

#### Scenario: Rejecting an ambiguous principal and fee
- **WHEN** notification evidence contains a principal, fee, and total without an unambiguous supported settlement interpretation
- **THEN** no guessed amount is committed and the event is retained for review

#### Scenario: Rejecting silent fractional truncation
- **WHEN** the only supported amount is `IDR 50,000.50`
- **THEN** the backend does not truncate it to 50000 and creates no ledger effect

### Requirement: Backend Reference and Classification Validation
Before a financial write, the system SHALL revalidate proposed references against current active ownership, hierarchy, category kind, and account eligibility.

#### Scenario: Required behavior and constraints
- **WHEN** a proposed notification interpretation is checked before a financial write
- **THEN** the following required behavior and constraints hold:

  Before a financial write, the system SHALL revalidate proposed references against current active ownership, hierarchy, category kind, and account eligibility. Ordinary liquid operations SHALL NOT use investment positions or mutate positions, goal progress, debt balances, allocations, or recurring rules. Kakeibo SHALL be a valid transaction-level value independent of category naming; movements SHALL use the canonical economic classification rule. An invalid proposed reference SHALL NOT be written and SHALL NOT cause a generic account, liquid pocket, or category to be created; the event then falls back to deterministic processing, which records only what the backend can prove or leaves the event for review. Unresolved account names follow the account-mapping confirmation flow. Existing deterministic instrument-provisioning rules remain separate from the AI processor.

#### Scenario: Detecting an account archived during inference
- **WHEN** a proposed source account becomes archived after context construction but before application
- **THEN** the backend rejects that reference and creates no transaction against the archived account

#### Scenario: Rejecting a fabricated pocket or foreign category
- **WHEN** a model proposes a nonexistent pocket or a category owned by another user
- **THEN** the backend neither creates nor uses that reference
- **AND** the event falls back to deterministic processing, which records only backend-proven facts or leaves the event for review

#### Scenario: Classifying two expenses in the same category independently
- **WHEN** two purchases share an expense category but have different supported spending purposes
- **THEN** their validated Kakeibo classifications can differ without changing the category definition

### Requirement: OpenAI Operational Provider With Explicit Retention Policy
The processor SHALL use the official OpenAI API with one configured model from a fixed backend allowlist of operational models.

#### Scenario: Required behavior and constraints
- **WHEN** the notification processor or an authorized development dry run invokes the provider
- **THEN** the following required behavior and constraints hold:

  The processor SHALL use the official OpenAI API with one configured model from a fixed backend allowlist of operational models. It SHALL use a tool-less structured-output request with response storage disabled. For reasoning models it SHALL permit only `none` or `low` reasoning effort, using the configured default when none is set; chat models SHALL be sent without a reasoning parameter. The system SHALL require `OPENAI_API_KEY`, SHALL remain disabled without valid opt-in configuration, and SHALL NOT silently select a different model, provider, reasoning level, or paid fallback. An owner-authorized development dry run MAY invoke the same provider only when separately enabled; it SHALL not enable the normal worker or ledger writes. Documentation SHALL state that OpenAI API inputs are not used for training by default but standard abuse-monitoring retention may be up to 30 days unless the configured project has separately approved retention controls.

#### Scenario: Configuring a permitted low-reasoning model
- **WHEN** enabled operational configuration names an allowlisted reasoning model with `low` reasoning and an available OpenAI credential
- **THEN** the processor issues a tool-less structured-output request with response storage disabled

#### Scenario: Configuring an unsupported model or reasoning effort
- **WHEN** enabled operational configuration names a model outside the allowlist or a reasoning effort other than `none` or `low`
- **THEN** external processing is rejected before real notification content is sent

#### Scenario: Losing OpenAI API access
- **WHEN** the configured OpenAI credential or model access is denied
- **THEN** accepted events remain recoverable with an explicit provider failure and no automatic fallback

#### Scenario: Keeping inference opt-in
- **WHEN** the feature is disabled or its required credential is missing
- **THEN** the application remains available and sends no notification data to an external model

#### Scenario: Isolating a local dry run from operational AI
- **WHEN** an owner invokes an explicitly enabled development dry run while operational AI remains disabled
- **THEN** the system may return one validated proposal without starting the worker or creating a ledger effect

### Requirement: Minimized and Sanitized External Data
The system SHALL send only the notification fields and owned context needed for interpretation. Authentication secrets, account numbers, OTPs, device identifiers, receipt contents, arbitrary raw extras, and unrelated personal metadata SHALL be excluded or redacted. Diagnostics and evaluation reports SHALL NOT contain real notification text, personal transaction history, credentials, or unsanitized provider error bodies.

#### Scenario: Sanitizing a banking notification
- **WHEN** captured notification fields contain an account number, OTP, or device metadata
- **THEN** those values do not appear in the outbound model request or diagnostics

#### Scenario: Handling an error body that echoes the prompt
- **WHEN** a provider error includes request content or authorization details
- **THEN** only a safe error classification is exposed or logged

### Requirement: Synthetic OpenAI Configuration Benchmark
Model evaluation SHALL use a versioned wholly synthetic corpus mimicking supported Indonesian notification formats and synthetic registered context, not exported or merely anonymized real records.

#### Scenario: Required behavior and constraints
- **WHEN** an authorized synthetic notification benchmark is run
- **THEN** the following required behavior and constraints hold:

  Model evaluation SHALL use a versioned wholly synthetic corpus mimicking supported Indonesian notification formats and synthetic registered context, not exported or merely anonymized real records. The runner SHALL apply the same entrance routing as production: definite ignored/non-candidate events SHALL be scored separately without external inference; deterministic Stockbit events SHALL be reported as a non-model route; only candidate non-Stockbit events SHALL be sent to the selected allowlisted model and counted in model-quality metrics. Configurations compared in one evaluation SHALL use the same prompt, schema, model-eligible cases, and parameters apart from the model or reasoning effort under test. Reports SHALL identify provider/model/reasoning effort, prompt and fixture versions, routing counts, model sample counts, repeats, schema validity, fact accuracy, reference accuracy, category/Kakeibo accuracy, movement precision/recall, safe abstention, token usage when returned, and latency percentiles. Provider failures SHALL count as unsuccessful model-eligible cases. Aggregate scores SHALL NOT hide unsafe amounts, references, or false movement merges.

#### Scenario: Comparing permitted reasoning configurations fairly
- **WHEN** one allowlisted reasoning model is evaluated with `low` and `none` reasoning
- **THEN** each configuration is scored against the same synthetic expected outcomes and its unsuccessful requests remain visible in the report

#### Scenario: Excluding deterministic routes from model-quality scoring
- **WHEN** a synthetic fixture is ignored by the entrance filter or routed to deterministic Stockbit processing
- **THEN** the report records that route without a model request and excludes it from model-quality metrics while preserving a separate deterministic-route result

#### Scenario: Refusing evaluation against private runtime data
- **WHEN** a benchmark run attempts to obtain real notifications or ledger records
- **THEN** the run is refused without sending that data

#### Scenario: Preventing a misleading passing score
- **WHEN** a model has a high overall score but its validated decision would write a wrong amount, foreign account, or false movement match
- **THEN** the report marks the safety gate failed rather than recommending operational activation

#### Scenario: Exposing rejected model proposals
- **WHEN** trusted validation rejects an unsafe model proposal without a ledger write
- **THEN** the synthetic-only report retains the raw proposal, trusted decision, and safe rejection reason, and counts the proposal as a model error rather than correct

#### Scenario: Scoring a notification sequence
- **WHEN** the corpus contains the fictional sequence "myBCA debit Rp 500.000, GoPay credit 'Tabungan by Jago' Rp 500.000, Jago 'received Rp500.000 from GoPay', then a Jago pocket move two minutes later", each event replayed on its own without neighbours
- **THEN** the report SHALL score each event as an ordinary observed leg or complete movement against its expected outcome, SHALL leave the duplicate decision to the backend tests, and SHALL name the fixture version `synthetic-notifications-6` and prompt version `notification-interpretation-13`

#### Scenario: Enforcing the evaluation budget
- **WHEN** a requested live synthetic run's conservative estimate exceeds its configured per-run dollar cap
- **THEN** the runner refuses before sending an OpenAI request and reports the estimate and cap without exposing credentials

#### Scenario: Recording the shape of an invalid synthetic reply
- **WHEN** a synthetic benchmark request ends in `provider_invalid_output`
- **THEN** the report row SHALL keep the failure class, field paths with error types, the incomplete reason, output tokens, the reply's outcome and direction when decodable, which reference fields are null, string field lengths, the mappings count and the raw synthetic reply text up to 4,000 characters
- **AND** production processing SHALL NOT capture reply text, because only the benchmark enables that capture

#### Scenario: Scoring an incomplete model record
- **WHEN** a synthetic reply is valid for the sent schema but proposes a `record` without a required reference
- **THEN** the report SHALL count it as schema-valid, as a validation rejection with the code `model_uncertain`, and in a separate incomplete-record count that names the missing reference
- **AND** it SHALL NOT count as correct for classification, references or the validated outcome

#### Scenario: Scoring unrecognised wording
- **WHEN** the corpus contains synthetic wording the fixed rules do not recognise, such as a Jago "added into … Locked Pocket" top-up, a top-up naming its source, an unrecognised income, and reminders or future credits that must stay ignored
- **THEN** each SHALL be sent to the model with `needs_reading` and scored against the expected reading, and a move without a named source SHALL be scored as an owner confirmation whose suggested source is reported, never as a recorded movement

### Requirement: Structured Output Validation Matches the Sent Schema
The provider boundary SHALL accept as a well-formed proposal every completed reply that satisfies the JSON schema sent with the request, and SHALL report `provider_invalid_output` only for a reply that violates that schema, is empty, is not JSON, is a refusal, is incomplete, or is not a readable response. Rules the sent schema cannot express SHALL be applied by backend validation after parsing, never as an invalid provider output.

#### Scenario: Schema-valid record without a category
- **GIVEN** the model replies `outcome` `record`, direction `expense`, an owned `account_id`, `category_id` null and every other field valid for the sent schema
- **WHEN** the reply is parsed
- **THEN** the provider SHALL return the proposal without `provider_invalid_output`
- **AND** backend validation SHALL reject it with the existing code `model_uncertain` before any financial write

#### Scenario: Reply longer than the sent bound
- **WHEN** a completed reply has a 161-character `description` while the sent schema allows at most 160
- **THEN** the provider SHALL raise `provider_invalid_output` with the failure class `schema_mismatch`, the field `description` and the error type `string_too_long`
- **AND** no ledger row SHALL be created from that reply

#### Scenario: Refusal
- **WHEN** the reply contains a refusal item and no output text
- **THEN** the provider SHALL raise `provider_invalid_output` with the failure class `refusal`

#### Scenario: Incomplete response
- **WHEN** the response status is `incomplete` with the reason `max_output_tokens` or `content_filter`
- **THEN** the provider SHALL raise `provider_invalid_output` with the failure class `incomplete` and that reason
- **AND** any partial text SHALL NOT be parsed

#### Scenario: Reply that is not JSON
- **WHEN** a completed reply's text cannot be decoded as JSON
- **THEN** the provider SHALL raise `provider_invalid_output` with the failure class `json_decode`

#### Scenario: Unreadable response body
- **WHEN** the response body has no status or cannot be read as a Responses API object
- **THEN** the provider SHALL raise `provider_invalid_output` with the failure class `malformed_response`

### Requirement: Content-Free Invalid Output Diagnostics
For every `provider_invalid_output` the system SHALL record only a content-free diagnosis: the failure class, the incomplete reason when present, schema field paths with their validation error types, output token count, model, reasoning effort and prompt version. It SHALL NOT log or store reply text, notification text, field values or provider error bodies. No new stored or API-visible error code SHALL be introduced.

#### Scenario: Diagnosing a schema mismatch in production
- **GIVEN** a real notification whose reply fails the sent schema at `description`
- **WHEN** the worker handles the failure
- **THEN** the log line SHALL contain the event identifier, `schema_mismatch`, `description:string_too_long`, the output token count, model, effort and prompt version
- **AND** it SHALL NOT contain the description, the merchant, the notification text or any other reply value
- **AND** the event SHALL continue through the existing retry and fallback with the existing error codes

#### Scenario: Field paths never carry values
- **WHEN** a reply fails inside `mappings`
- **THEN** the recorded field path SHALL use schema property names and list positions only, such as `mappings.0.alternatives`
- **AND** a key the schema does not define SHALL be recorded as `?`, never by its name

### Requirement: Model Reading of Unrecognised Wording
When the model is available, a notification from a supported app that passes the noise, promotion, headline, currency and amount checks but whose wording the fixed rules do not recognise SHALL be read by the model instead of being held as `settlement_unproven` or ignored. The backend SHALL accept the reading only with verbatim amount and activity quotes, a direction that agrees with any direction cue the rules found, and confidence at or above the review threshold.

#### Scenario: Unrecognised settled wording is read
- **WHEN** Jago reports "You've added Rp47.619 into Bayar Kredit Locked Pocket." and the model is available
- **THEN** the event SHALL be queued for the model rather than held as `settlement_unproven`
- **AND** an accepted reading of a move into "Bayar Kredit Locked" SHALL continue through the normal mapping, source and record checks

#### Scenario: An unsure reading goes to review
- **WHEN** the model reads unrecognised wording with confidence below the review threshold, or quotes words absent from the notification
- **THEN** the event SHALL be `needs_review` with `wording_unconfirmed`
- **AND** no ledger row SHALL be written

#### Scenario: The model judges unrecognised wording as noise
- **WHEN** the model answers `ignored` for an unrecognised reminder such as "Tagihan Rp150.000 jatuh tempo besok"
- **THEN** the event SHALL be `ignored` and no ledger row SHALL be written

#### Scenario: Model unavailable
- **WHEN** unrecognised wording arrives while the model is disabled or misconfigured
- **THEN** the event SHALL be `needs_review` with `settlement_unproven` as before

### Requirement: Stored Model Reading
An accepted reading SHALL be stored on the event with its direction, quoted pocket names, whether a source was named, any suggested source, confidence and prompt version. Later steps of that event SHALL use the stored reading without asking the model again. Retrying the event SHALL discard it.

#### Scenario: Source answer reuses the reading
- **WHEN** the owner answers the source question of a model-read move
- **THEN** the move SHALL be recorded from the stored reading without another model call

#### Scenario: Retry reads afresh
- **WHEN** the owner retries an event with a stored reading
- **THEN** the reading SHALL be cleared and the model SHALL read the notification again

### Requirement: Settled Refund Notifications Resolve As Income
The deterministic notification parser and fact collector SHALL classify settled refund notifications as `income`, taking precedence over embedded payment wording (`Pembayaran`, `Payment`, `paid`), extracting the refunded merchant cleanly with `category_hint = "Refund"`. A settled refund that names the failed order SHALL stay settled. Pending, requested, or failed refund notifications SHALL NOT be classified as settled income or expense.

#### Scenario: ShopeePay settled refund quoting original payment
- **WHEN** `com.shopeepay.id` or `com.shopee.id` posts title `"Pengembalian dana sebesar Rp42.500 berhasil"` and body `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."`
- **THEN** deterministic fact collection resolves `status = "candidate"`, `direction = "income"`, `amount = 42500`, clean counterparty `"Cloud Services"`, and `category_hint = "Refund"`
- **AND** it does not classify the notification as `expense`.

#### Scenario: English payment refund notification
- **WHEN** a supported bank or wallet posts `"Your payment of Rp75.000 to Studio Awan has been refunded."`
- **THEN** deterministic fact collection resolves `direction = "income"` and `amount = 75000` instead of `expense`.

#### Scenario: Pending or failed refund notice is not recorded
- **WHEN** a supported app posts `"Pengembalian dana sebesar Rp42.500 sedang diproses"` or `"Pengembalian dana sebesar Rp42.500 gagal"`
- **THEN** deterministic fact collection marks the notification `ignored` (`hard_noise`) and creates no ledger transaction.

#### Scenario: Older companion sending conflicting outbound hint fails safe
- **WHEN** a settled refund notification arrives with legacy `expected_direction = "out"` from an older companion build
- **THEN** the backend preserves its `conflicting_mobile_direction` guard, parks the event as `needs_review`, and creates no expense transaction.

#### Scenario: Settled refund naming the failed order
- **WHEN** GoPay posts "Pengembalian dana Rp42.500 berhasil karena pesanan gagal"
- **THEN** fact collection resolves `direction = "income"` and `amount = 42500` without a model reading

#### Scenario: Refund still running after a failed order
- **WHEN** a supported app posts "Pengembalian dana Rp42.500 karena pesanan gagal sedang diproses" or "Pengembalian dana Rp42.500 tidak berhasil"
- **THEN** the notification is `ignored` and creates no ledger transaction
