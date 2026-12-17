# Proposal: Source-Pocket Quick Options, Safe Bibit Capture, and Text-Capture Transfer Verbs

- **Change Name:** `add-source-pocket-quick-options-bibit-and-capture-verbs`
- **Status:** Approved by owner on `2026-12-11`
- **Branch:** `feat/source-pocket-quick-options-and-bibit-capture` (from `origin/main` `8ea087ee`)

## Why
Daily usage exposed three concrete friction points in the backend notification and quick-capture pipelines:
1. **Notification-bar friction for unnamed Jago transfers:** `source_pocket_gate` sends `suggested_account_id` without inline option labels, forcing the owner to unlock and open the Android companion app to pick a Jago pocket even when they answer every other prompt directly from the notification shade.
2. **Unmonitored Bibit monthly auto-topups:** `com.bibit.bibitid` is not in `SUPPORTED_PACKAGES`, so monthly `RDN BCA -> Bibit` automatic investment top-ups are never captured or observed. Real Bibit notification wording has not been captured yet, so speculative auto-booking regexes would risk misrecording mutual-fund top-ups as ordinary spending.
3. **Silent bank moves and credit-bill text capture gaps:** Some real movements (such as Jago GoPay pocket to another Jago pocket, or SPayLater bill amounts) emit no usable push notification. Typing natural Indonesian phrasing in `Tulis transaksi` (`N` shortcut) currently misses common transfer verbs (`transfer`, `tf`, `geser`) and parses `"bayar <credit account> ... dari <source>"` as an expense instead of a credit-bill movement.

## Expected Outcome
- Unnamed Jago `source_pocket` confirmation payloads include up to 2 bounded `quick_options` (`id` and sanitized `label`) so compatible companions can resolve common pockets in one tap from the notification shade, while older companions ignore the extra field safely.
- Settled `com.bibit.bibitid` notifications carrying an amount are accepted by `/api/ingest` and held safely in `Tinjau` (`needs_review`, `bibit_topup_review_required`) without creating an ordinary expense, while unsettled or promotional Bibit alerts are ignored as noise.
- `Tulis transaksi` parses Indonesian transfer verbs (`transfer`, `tf`, `geser` with `ke`) as bilateral movements and parses `"bayar [tagihan] <credit account> ..."` as a credit-bill movement into that owned credit account.

## What Changes
- **`backend/app/services/notification_source_pocket.py`:** Populate optional `quick_options` (at most 2 eligible source options, ordered by suggestion then default/main pocket then deterministic order) in `source_pocket` confirmation questions.
- **`backend/app/services/notification_evidence.py`, `notification_resolution.py`, `notification_processing.py`:** Register `com.bibit.bibitid` (`institution = "bibit"`, label `"Bibit"`), ignore unsettled/promotional Bibit alerts like Stockbit, and route settled Bibit amount candidates to `needs_review` (`bibit_topup_review_required`) before any liquid expense booking.
- **`backend/app/services/capture_parsing.py`, `capture_resolution.py`, `text_capture.py`:** Support `transfer` (excluding `transfer masuk`), `tf`, and `geser` movement verbs, and detect credit-bill payment phrasing targeting an owned active `credit` account (`movement_form = "credit_payment"`).
- **Tests:** Add focused unit and DB-backed regression tests covering all three areas and negative paths.

## Non-Goals
- No `OVO` (`ovo.id`) package support.
- No speculative Bibit auto-booking regex or automatic `investment_topups` mutation before real monthly Bibit notification wording is observed.
- No Web UI form changes (covered in Batch 2) and no Android companion code changes (covered in Batch 1B).
- Local verification only; no direct production server access or deployment from this change.

## Capabilities
- **New capabilities:** None. Existing project capabilities remain: `database`, `deployed`, `money`, `personal-data`, `background-jobs`, `api-consumers`, `multi-user`, `llm`.
- **Modified specs:**
  - `notification-ingestion`
  - `text-capture`

## Impact
- **Database:** No schema migration required (`active_question` is JSONB, `processing_state` and `error_code` are text).
- **API:** Additive optional `quick_options` field on `source_pocket` confirmation payloads; backward-compatible with companions `>= 1.6.0`.
- **Risk:** Low. Existing Jago, BCA, GoPay, ShopeePay, Stockbit, and text-capture expense/income flows remain unchanged.
