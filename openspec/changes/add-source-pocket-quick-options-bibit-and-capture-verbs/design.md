# Design: Source-Pocket Quick Options, Safe Bibit Capture, and Text-Capture Transfer Verbs

## Context
This is Batch 1A of the 2026-12-11 usage-audit improvement wave (`research/notes/2026-12-11-usage-audit-batches-plan.md`). It pairs with mobile Batch 1B (`fix-companion-parser-notifications-and-bibit`) via an additive, backward-compatible API contract.

## Goals and Non-Goals
- **Goals:**
  - Supply up to 2 sanitized inline `quick_options` on `source_pocket` questions so the companion can render 1-tap notification actions without a pre-display network fetch.
  - Capture real `com.bibit.bibitid` notifications safely into `Tinjau` while rejecting Bibit market/promo noise, never misbooking mutual-fund top-ups as ordinary expenses.
  - Make `Tulis transaksi` handle everyday Indonesian movement verbs (`transfer`, `tf`, `geser`) and credit-bill payment phrasing (`bayar spaylater ... dari ...`).
- **Non-Goals:**
  - Never preselect or auto-submit a source pocket from `quick_options`; the owner still explicitly taps one choice.
  - Never invent or guess Bibit auto-debit wording before observing real notifications.
  - Never allow `credit` accounts as income targets or as credit-to-credit movements.

## Decisions

### D1. Inline `quick_options` on `source_pocket` confirmation payloads
- In `notification_source_pocket.py`, `source_pocket_gate` adds `"quick_options": [{"id": ..., "label": ...}, ...]` (at most 2 items) to the stored `active_question`.
- Selection order (deduplicated, strictly from `options`, never including `excluded_account_id`):
  1. `suggested_account_id` (learned favourite or model-suggested move source or default pocket) if present.
  2. Default/main Jago pocket (`default_pocket_id(parent, options)`) if not already first.
  3. Next eligible pocket in deterministic order if fewer than 2 items exist.
- Labels use the same `Parent · Pocket` (or pocket name for Jago-only options) sanitized via `sanitize_text(...)[:150]`.
- **Rejected alternative:** Fetching `/source-pockets` from the phone inside `SendWorker` before posting the notification. Rejected because it adds latency and extra failure modes while the backend already loads `options` inside `source_pocket_gate`.

### D2. Safe Bibit (`com.bibit.bibitid`) ingestion without speculative auto-booking
- Add `"com.bibit.bibitid": "bibit"` to `SUPPORTED_PACKAGES` (`notification_evidence.py`) and `"bibit": "Bibit"` to `INSTITUTION_LABELS` (`notification_resolution.py`).
- Extend the broker/investment noise guard (`institution in {"stockbit", "bibit"}`) so unsettled or promotional Bibit notifications (NAV news, promo cashback, unrecognised headlines without settlement wording) are ignored as `promotional_or_market`.
- When a `bibit` notification is a settled candidate with a single IDR amount, `collect_facts` sets `status = "needs_review"` and `error_code = "bibit_topup_review_required"` (skipping generic AI liquid expense booking).
- The raw notification text is retained in `notification_events` for owner review in `Tinjau` and future deterministic parser design once real monthly auto-topup wording is observed.
- **Rejected alternative:** Letting generic AI interpret Bibit notifications as liquid expenses. Rejected because Bibit auto-topups are RDN-to-mutual-fund investment contributions (`investment_topups`), so booking them as expenses would inflate spending and corrupt RDN/investment balances.

### D3. Indonesian transfer verbs and credit-bill movement parsing in `Tulis transaksi`
- In `capture_parsing.py`:
  - Expand the transfer rule in `MOVEMENT_FORMS` to match `pindah`, `pindahkan`, `transfer` (with negative lookahead `(?!\s+masuk\b)` so `"transfer masuk ..."` remains income), `tf`, and `geser` whenever `ke` appears later in the sentence.
  - Add `"transfer"`, `"tf"`, and `"geser"` to `MOVEMENT_WORDS` so they do not pollute descriptions or merchant keys.
- For credit-bill payment phrasing (`"bayar [tagihan] <credit account> ..."` or `"lunasi [tagihan] <credit account> ..."`):
  - `capture_resolution.py` inspects active owned `credit` accounts (`type == "credit"`) alongside `liquid_leaves`.
  - When the owner's text names an owned active credit account as the target of `bayar`/`byr`/`lunasi` (not introduced by `pakai`/`pake`/`via`/`dari`), or after `ke` in a movement phrase (`pindah`/`transfer`/`tf`/`geser ... ke <credit account>`), resolve `kind = "movement"` with `target = credit_account_id` and require a liquid `source` (from `dari ...`, or ask `"Dari rekening mana?"` among `liquid_leaves` if omitted).
  - Recording reuses `create_bilateral_movement` (which already supports liquid -> credit bill payments and enforces `ensure_sufficient_funds` on the liquid source and `ensure_generic_movement_accounts` against credit-to-credit).
  - Ordinary expenses (`"bayar parkir 10rb"`, `"bayar makan 25rb"`) and credit purchases (`"bayar makan 25rb pakai spaylater"`) remain unaffected.
- **Rejected alternative:** Relying solely on the LLM normalizer to rewrite `"bayar spaylater 4,4jt dari shopeepay"` into a movement. Rejected because deterministic `parse_kind` owns `kind` (`text-capture` spec: deterministic money facts) and `liquid_leaves` currently excludes credit accounts from target resolution.

## Failure Behaviour & Compatibility
- Older Android companions (`< 2.4.9`) ignore unknown JSON keys (`quick_options`) via Gson and keep their existing `"Pilih sumber dana"` behavior.
- If a quick-option pocket is archived before the owner taps it, existing `confirm_source_pocket` validation rejects it cleanly with 409 `stale_confirmation` and never falls back to the main pocket.
- No DB schema migrations are needed; rollback is a standard code revert.

## Risks
- `"transfer ... ke ..."` could refer to transferring money to another person (expense) rather than an owned account. Mitigation: `capture_resolution` only auto-records as a movement when both source and target resolve to owned accounts (or asks the owner to pick the target account when unknown, where the owner can also switch kind if needed). Wait: if someone types `"transfer 100rb ke Budi"`, neither `Budi` nor a target owned account matches, so let's scope `transfer`/`tf`/`geser` carefully: treat `transfer`/`tf`/`geser ... ke ...` as a movement **only when the target after `ke` matches an owned account (or alias)**, while `pindah`/`pindahkan ... ke ...` always stays a movement! That eliminates false-positive movement classification on `"transfer 100rb ke Budi"`!
  - Let's record that explicitly in D3 and the `text-capture` delta spec!
