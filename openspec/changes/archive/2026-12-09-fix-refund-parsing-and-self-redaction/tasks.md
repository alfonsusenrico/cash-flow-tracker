# Tasks: Fix Refund Notification Classification and Owner-Alias Redaction Round-Trip

## Phase 1: Refund Parsing and Direction Precedence
- [x] 1.1 Update `backend/app/services/notification_parser.py` to add settled Indonesian and English refund patterns before payment/debit patterns (extracting `direction="in"`, clean merchant without trailing status words, and `category_hint="Refund"`), and guard `JAGO_PAYMENT_*` and `DEBIT_PATTERN` against refund wording.
  - Evidence: Targeted unit tests in `backend/tests/test_refund_parsing.py` verify ShopeePay, Bank Jago, and English refunds parse as `income` with clean counterparty, while non-refund payments keep existing behaviour.
- [x] 1.2 Update `backend/app/services/notification_evidence.py` to add settled refund recognition taking precedence over `OUT_PATTERN` when refund wording quotes an original payment, while ensuring pending, requested, or failed refund notices (`sedang diproses`, `diajukan`, `gagal`, `pending`, `failed`) never classify as settled `income` or `expense`, and preserving `conflicting_mobile_direction` for legacy `expected_direction="out"`.
  - Evidence: Unit and DB-backed tests in `backend/tests/test_refund_parsing.py` covering settled refunds, unsettled/failed refunds, and legacy mobile `expected_direction="out"` conflict.
- Expected Result: Backend deterministic parsing and fact collection resolve settled refunds as `income` with clean merchant metadata and never force them to `expense`.

## Phase 2: Owner-Alias Redaction Span Restoration
- [x] 2.1 Add `sanitize_with_spans` and `restore_owner_names` in `backend/app/services/notification_context.py` (keeping `sanitize_text` behaviour identical for all outbound callers).
  - Evidence: Pure unit tests in `backend/tests/test_self_redaction_roundtrip.py` covering single-span, repeated-span, multi-span positional, ambiguous-span fallback, hallucinated `[SELF]`, literal owner `[SELF]` preservation, and max-length truncation.
- [x] 2.2 Wire local span capture and restoration into `backend/app/services/purpose_questions.py` and `backend/app/services/purpose_normalization.py` so `answer_purpose` keeps sending `[SELF]` to OpenAI and restores matched spans before saving `transactions` and `merchant_memory`.
  - Evidence: DB-backed tests in `backend/tests/test_self_redaction_roundtrip.py` asserting outbound prompt has `[SELF]` (no alias) while saved transaction `name`, `merchant`, and `merchant_memory` hold the restored text.
- [x] 2.3 Wire local span capture and restoration into `backend/app/services/text_capture.py`, `backend/app/services/capture_resolution.py`, `backend/app/services/capture_normalization.py`, and `backend/app/services/history_suggestions.py`.
  - Evidence: Tests in `backend/tests/test_self_redaction_roundtrip.py` verifying restored `description`, `merchant`, tags, and history suggestion proposals, plus safe fallback on unmapped `[SELF]` / `[UNTRUSTED_MARKER]`.
- Expected Result: Zero outbound PII regression and zero `[SELF]` / `[UNTRUSTED_MARKER]` leaks into stored transactions, memory, tags, or history suggestions.

## Phase 3: Full Verification, Review, and Delivery
- [x] 3.1 Run Flyway `V1`–`V60` on disposable local PostgreSQL 16 and execute the full backend `pytest` suite (reporting exact pass/skip/fail counts), plus `openspec validate --all --strict` and `git diff --check`.
  - Evidence: Recorded in `openspec/changes/fix-refund-parsing-and-self-redaction/verification.md` with exact revision, command outputs, and synthetic test scope.
- [x] 3.2 Perform change review, present verification proof for owner acceptance, archive the OpenSpec change, and push branch `fix/refund-parsing-and-self-redaction` (opening a PR only if requested; never approving or merging).
  - Evidence: Clean `git status`, archived change under `openspec/changes/archive/`, pushed branch reported to owner.
- Expected Result: Verified, archived backend bug-fix branch ready for owner review and merge.
