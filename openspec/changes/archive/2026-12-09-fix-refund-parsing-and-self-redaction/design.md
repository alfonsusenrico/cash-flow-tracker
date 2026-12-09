# Design: Fix Refund Notification Classification and Owner-Alias Redaction Round-Trip

## Context
Cash Flow Tracker's notification pipeline computes deterministic facts (`notification_parser.py` and `notification_evidence.py`) before optional LLM interpretation, and sends owner-name-redacted text (`[SELF]`) whenever user-provided text is sent to OpenAI (`purpose_questions.py`, `capture_resolution.py`, `history_suggestions.py`). Two contract gaps broke those invariants:
1. Refund notifications embed payment words (`Pembayaran sebesar Rp... ke <merchant> telah dikembalikan`, `Your payment of Rp... has been refunded`), so outgoing payment patterns fired while refund inflow patterns did not exist.
2. Owner-alias redaction was one-way: `[SELF]` went out to OpenAI, returned in `description` / `merchant`, and was persisted literally into `transactions` and `merchant_memory`.

## Goals and Non-Goals
- **Goals:**
  - Deterministically classify settled Indonesian and English refund confirmations as `income` across all supported institutions, extracting the clean merchant name and `category_hint = "Refund"`.
  - Keep unsettled, pending, requested, or failed refund notifications from being auto-recorded as settled income.
  - Keep all owner-alias redaction intact on outbound LLM payloads while locally restoring redacted spans before persisting any model output to `transactions`, `tags`, `merchant_memory`, or `history_suggestions`.
- **Non-Goals:**
  - Changing LLM prompt contracts, model selection, or provider settings.
  - Bypassing `conflicting_mobile_direction` when an older phone sends a conflicting direction hint.
  - Adding database migrations or modifying historical rows.

## Decisions

### D1. Refund detection runs before outgoing payment regexes and overrides `OUT_PATTERN`
- **Decision:** Introduce explicit settled-refund matching in `notification_parser.py` (checked before Jago/QRIS/debit expense patterns) and `REFUND_SETTLED_PATTERN` + `REFUND_CONTEXT_PATTERN` in `notification_evidence.py`. When a notification contains refund wording alongside payment wording (`Pembayaran`, `Payment`, `paid`):
  - Outgoing payment regexes (`JAGO_PAYMENT_WITH_POCKET_PATTERN`, `JAGO_PAYMENT_SIMPLE_PATTERN`, `DEBIT_PATTERN`) are suppressed when refund wording is present so they cannot misclassify a refund as `out`.
  - In `collect_facts()`, if `REFUND_SETTLED_PATTERN` matches (and `HARD_NOISE_PATTERN` does not), direction resolves to `"income"` and `settled` is `True` even if `OUT_PATTERN` also matched `Pembayaran` / `paid`.
  - If refund wording is present *without* settlement wording (for example, `"Permintaan pengembalian dana Rp42.500 diajukan"` or `"sedang diproses"` or `"gagal"`), it is never forced to `expense` and never forced to settled `income`: `HARD_NOISE_PATTERN` ignores failures/in-progress states, and ambiguous unsettled wording falls through to `needs_reading` / `needs_review`.
- **Rejected alternative:** Adding a single ShopeePay-only regex without fixing `OUT_PATTERN` precedence. Rejected because GoPay, Bank Jago, and myBCA refunds also embed payment wording (`Pembayaran` / `Payment`) and would still hit `OUT_PATTERN` or `JAGO_PAYMENT_SIMPLE_PATTERN`.

### D2. Structured refund parser extracts clean merchant and `category_hint = "Refund"`
- **Decision:** Parse settled refund patterns such as:
  - `"Pengembalian dana sebesar Rp<amt> berhasil"` + optional `"Pembayaran sebesar Rp<amt> ke <merchant> telah dikembalikan"` (ShopeePay / Indonesian e-wallets)
  - `"Pembayaran sebesar Rp<amt> ke <merchant> telah dikembalikan"` / `"Dana sebesar Rp<amt> dari <merchant> telah dikembalikan"`
  - `"Refund of Rp<amt> from <merchant> ..."` / `"Your payment of Rp<amt> to <merchant> has been refunded"`
  Extract the merchant cleanly (stripping trailing `"telah dikembalikan"`, `"berhasil"`, `"has been refunded"`, punctuation), set `event_class = "income"`, `direction = "in"`, and `category_hint = "Refund"` (already listed in `EXTERNAL_SOURCE_HINTS` in `notification_resolution.py`).
- **Rejected alternative:** Leaving counterparty generic (`"Refund"`). Rejected because keeping the clean merchant (`"Cloud Services"`) improves descriptions, merchant memory, and reimbursement/refund visibility.

### D3. Keep `conflicting_mobile_direction` intact for backward-safe rollout
- **Decision:** Do not disable or bypass `conflicting_mobile_direction` when `expected_direction = "out"` arrives from an un-updated companion (`<= 2.4.7`). The backend detects `direction = "income"`, sees the mismatch with the old phone's `"out"`, and parks the event in `needs_review` (`conflicting_mobile_direction`) rather than recording a wrong expense. Once the paired Android fix ships (`>= 2.4.8`), both sides agree on `income` and record automatically.
- **Rejected alternative:** Silently ignoring `expected_direction` on refunds. Rejected because silent overrides weaken the cross-boundary discrepancy check specified in `ai-notification-processing`.

### D4. Local span capture and restoration in `notification_context.py`
- **Decision:** Add two pure functions alongside `sanitize_text`:
  - `sanitize_with_spans(value: str | None, identity: str | list[str] | None = None) -> tuple[str, list[str]]`: executes the exact same redaction as `sanitize_text` (`sanitize_text` delegates to it) and also returns the ordered list of original owner-name substrings that `redact_owner_names` replaced with `[SELF]`. The spans stay strictly in server memory and are never added to any outbound model payload.
  - `restore_owner_names(value: str | None, redacted_spans: list[str], *, raw_source: str | None = None, fallback: str | None = None, max_length: int | None = None) -> str | None`:
    1. If `value` contains `[SELF]`:
       - When `value.count("[SELF]") == len(redacted_spans)` (and `len(redacted_spans) > 0`), replace each `[SELF]` positionally with its original substring.
       - Else when `redacted_spans` contains exactly one distinct original substring (case-preserving unique set size 1), replace every `[SELF]` with that substring (covers repeated mentions or single-field echoes such as `merchant = "[SELF].example"`).
       - Else (multiple distinct aliases redacted ambiguously, or zero spans redacted meaning model hallucinated `[SELF]`), return `fallback` (bounded to `max_length` if given).
    2. If `value` contains `[UNTRUSTED_MARKER]`: restore to `[SELF]` only if `raw_source` literally contained `[SELF]`; otherwise return `fallback`.
    3. Re-apply whitespace normalisation and `max_length` after restoration so restored values always respect DB/schema bounds (`160` for `name`/`description`, `120` for `merchant`, `40` for tags).
- **Rejected alternative 1:** Stopping `redact_owner_names` from matching inside domains (for example skipping tokens adjacent to `.`). Rejected because it leaks the owner's full name/username to OpenAI whenever they type their personal domain or handle, AND fails whenever the owner legitimately writes their own name outside a domain (e.g. `"kado buat Raka"` or `"sertifikat Raka"`).
- **Rejected alternative 2:** Instructing the LLM to omit `[SELF]`. Rejected because the model cannot know what text was redacted, so omitting it silently destroys the domain/name the owner intentionally typed.

### D5. Apply restoration across all three LLM text-normalisation paths
- **Decision:** Wire `sanitize_with_spans` + `restore_owner_names` into:
  1. `purpose_questions.py` + `purpose_normalization.py`: capture spans from `answer["text"]` in `prepare_answer`, restore `name` (fallback: `answer["text"]`) and `merchant` (fallback: `None`) immediately after `validate_normalization`, before `apply_answer` writes `transactions` and `merchant_memory`.
  2. `text_capture.py` + `capture_resolution.py` + `capture_normalization.py`: capture spans from `request["text"]` in `prepare_capture`, restore `description` (fallback: `None` so deterministic `facts["description"]` is used), `merchant` (fallback: `None`), and new tag names (drop tag if literal `[SELF]`/`[UNTRUSTED_MARKER]` remains), and reject `item_group` if it contains `[self]`/`[untrusted_marker]`.
  3. `history_suggestions.py`: capture per-row spans from `row["name"]` and `row["merchant"]` when building batch context, and restore `Proposal.name` (fallback: `row["name"]`) and `Proposal.merchant` (fallback: `row["merchant"]`) in `validated_proposals`.
- **Rejected alternative:** Fixing only `purpose_questions.py`. Rejected because `text_capture.py` and `history_suggestions.py` share the identical outbound-redaction + model-description-persistence pattern.

### D6. Guard against `[SELF]` in `sanitize_text` callers on ledger writes
- **Decision:** Keep `notification_application.py`'s existing prompt-level exclusion of `[SELF]` intact; do not change `notification_interpretation` prompts in this change.

## Data, API, and Failure Behaviour
- **API contracts:** Unchanged request/response schemas for `/api/ingest/notifications`, `/api/ingest/notifications/{id}/answer-purpose`, `/api/capture/text`, and `/api/review/suggestions/runs`.
- **Database:** Zero schema migrations; rollback is a clean code revert.
- **Failure modes:**
  - Unsettled/failed refund notices (`sedang diproses`, `gagal`, `diajukan`, `pending`, `failed`): rejected as noise or left unrecorded, never auto-booked as `income` or `expense`.
  - Ambiguous multi-alias `[SELF]` mismatch in model output: falls back to owner's raw typed text (for `name`/`description`) or `None` (for `merchant`), guaranteeing no literal `[SELF]` or `[UNTRUSTED_MARKER]` reaches `transactions` or `merchant_memory`.

## Risks
- **False-positive refund match on promotional text:** Mitigated because `PROMOTIONAL_PATTERN` still catches offers without settled refund confirmations, and `REFUND_SETTLED_PATTERN` requires explicit completed refund wording (`berhasil`, `telah dikembalikan`, `has been refunded`, `refund ... successful`).
- **Restored length overflow:** Mitigated by truncating restored `name`/`description` to `160` chars, `merchant` to `120` chars, and rejecting restored tag names exceeding `40` chars.
