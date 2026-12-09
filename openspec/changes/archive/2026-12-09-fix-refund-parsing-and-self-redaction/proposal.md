# Proposal: Fix Refund Notification Classification and Owner-Alias Redaction Round-Trip

> Approved by owner: `2026-12-09`

## Why
Two real-world ingestion and normalisation defects corrupt transaction direction and stored labels:
1. **Refund notifications misclassified as expenses:** Refund confirmations routinely quote the original payment (for example, `"Pengembalian dana sebesar Rp42.500 berhasil"` with `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."`). Because `notification_parser.py` lacks a refund rule and `notification_evidence.py` matches `Pembayaran` in `OUT_PATTERN` while having no refund terms in `IN_PATTERN`, settled refunds are deterministically forced to `direction = "expense"`, inverting balances and spending totals.
2. **`[SELF]` redaction tokens persisted into ledger descriptions:** Before calling the LLM normaliser, `purpose_questions.py`, `capture_resolution.py`, and `history_suggestions.py` redact owner name aliases (including single-word aliases split at `.` inside domains like `rakapurnama.example`) to `[SELF]` for privacy. When the model echoes `[SELF]` in `description` or `merchant`, the backend writes `[SELF]` verbatim into `transactions` and `merchant_memory`.

## Expected Outcome
- Settled Indonesian and English refund notifications across supported financial apps (including ShopeePay, GoPay, Bank Jago, and BCA) deterministically resolve as `income` with the refunded merchant extracted cleanly and `category_hint = "Refund"`, while pending, requested, or failed refund notices never auto-record as settled income.
- Owner-typed purpose answers, typed text captures, and history suggestion proposals continue sending `[SELF]`-redacted text to the external model (zero outbound PII regression), while locally restoring matched owner-alias spans before saving `name`, `merchant`, tags, or `merchant_memory`, and never persisting literal `[SELF]` or `[UNTRUSTED_MARKER]` tokens.

## What Changes
- **Backend notification parsing & evidence (`backend/app/services/notification_parser.py`, `backend/app/services/notification_evidence.py`):**
  - Add settled refund recognition before outgoing payment regexes (`JAGO_PAYMENT_*`, `DEBIT_PATTERN`) to parse refund confirmations as `income` with clean merchant extraction and `category_hint = "Refund"`.
  - Add refund settlement/direction patterns in `notification_evidence.py` so settled refund phrasing takes precedence over embedded payment words (`Pembayaran`, `Payment`, `paid`), while pending/failed/requested refund wording remains excluded or unresolved.
- **Backend owner-alias redaction round-trip (`backend/app/services/notification_context.py`, `backend/app/services/purpose_questions.py`, `backend/app/services/purpose_normalization.py`, `backend/app/services/text_capture.py`, `backend/app/services/capture_normalization.py`, `backend/app/services/history_suggestions.py`):**
  - Add `sanitize_with_spans` and `restore_owner_names` helpers that capture redacted owner-alias substrings locally (never sent to the model) and restore `[SELF]` occurrences cleanly on model responses, falling back safely rather than persisting literal `[SELF]` or `[UNTRUSTED_MARKER]`.
- **Tests:** Add focused unit and database-backed regression tests covering settled/unsettled/failed refunds (Indonesian and English) and `[SELF]` restoration across purpose answers, text captures, and history suggestions.

## Non-goals
- No database schema migrations or automatic retroactive edits to existing production transactions.
- No changes to outbound LLM privacy boundaries (owner aliases, credentials, emails, and phone numbers remain redacted before calling external providers).
- No changes to the Android companion app in this change (handled in the paired mobile OpenSpec change `fix-companion-refund-classification`).
- No production deployment or production database queries in this change; verification runs strictly against local tests and disposable local PostgreSQL 16.

## Capabilities

### New Capabilities
*(None)*

### Modified Capabilities
- `ai-notification-processing`: Settled refund notifications resolve as `income` ahead of embedded payment wording, extracting the refunded merchant cleanly while rejecting unsettled or failed refund notices.
- `notification-purpose-questions`: Restoring locally captured owner-alias spans from normalised purpose answers so `[SELF]` never leaks into saved transaction names, merchants, or memory.
- `text-capture`: Restoring locally captured owner-alias spans from normalised capture outputs (description, merchant, tags, item group) so `[SELF]` never leaks into saved captures.
- `history-suggestions`: Restoring locally captured owner-alias spans from model proposals so `[SELF]` never leaks into suggested descriptions or merchants.

*(No new project capability is added to `AGENTS.md`; existing `money`, `personal-data`, `database`, and `llm` standards apply.)*

## Impact
- **Backend files:** `backend/app/services/notification_parser.py`, `backend/app/services/notification_evidence.py`, `backend/app/services/notification_context.py`, `backend/app/services/purpose_questions.py`, `backend/app/services/purpose_normalization.py`, `backend/app/services/text_capture.py`, `backend/app/services/capture_resolution.py`, `backend/app/services/capture_normalization.py`, `backend/app/services/history_suggestions.py`.
- **Tests:** New and updated pytest suites under `backend/tests/`.
- **Backward compatibility:** Older Android companions (`<= 2.4.7`) that send `expected_direction = "out"` for a refund will trigger the existing `conflicting_mobile_direction` guard on the backend and park safely in `Tinjau` instead of recording a wrong expense; updated companions (`>= 2.4.8`) agree on `income` and record automatically.
