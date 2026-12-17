# Tasks: Source-Pocket Quick Options, Safe Bibit Capture, and Text-Capture Transfer Verbs

## Phase 1: Source-Pocket Quick Options
- [x] 1.1 Update `backend/app/services/notification_source_pocket.py` so `source_pocket_gate` attaches up to 2 bounded `quick_options` (`id`, sanitized `label`) from eligible sources, prioritizing `suggested_account_id` and `default_pocket_id` while excluding `excluded_account_id`.
  - Evidence: Focused DB-backed tests verifying ordering, max-2 cap, target exclusion, and 409 rejection if a quick-option pocket is archived before reply.
- Expected Result: `source_pocket` confirmation payloads carry up to 2 safe inline choices while keeping existing `/source-pockets` and reply validation unchanged.

## Phase 2: Safe Bibit Notification Capture
- [x] 2.1 Register `com.bibit.bibitid` (`bibit`, `"Bibit"`) in `backend/app/services/notification_evidence.py` and `backend/app/services/notification_resolution.py`, ignore unsettled/promotional Bibit alerts, and route settled single-amount Bibit notifications to `needs_review` (`bibit_topup_review_required`) without automatic expense writes.
  - Evidence: Unit and DB-backed ingestion tests verifying settled Bibit top-up review routing (zero transactions written), promotional/unsettled Bibit ignoring, and non-regression on Stockbit/BCA/Jago/GoPay/ShopeePay.
- Expected Result: Real monthly Bibit auto-debit notifications are safely preserved in `Tinjau` with zero false expense booking.

## Phase 3: Text-Capture Transfer Verbs and Credit-Bill Movements
- [x] 3.1 Update `backend/app/services/capture_parsing.py`, `backend/app/services/capture_resolution.py`, and `backend/app/services/text_capture.py` to support `transfer` (excluding `transfer masuk`), `tf`, and `geser` own-account movements and `bayar`/`byr`/`lunasi` credit-bill movements targeting an owned active credit account.
  - Evidence: Unit and DB-backed tests covering `"tf 150rb dari jago gopay ke tabungan"`, `"transfer 100rb ke Budi dari BCA"` (stays expense), `"transfer masuk 500rb ke BCA"` (stays income), `"bayar spaylater 4,4jt dari shopeepay"` (bilateral liquid -> credit movement), missing funding source question (liquid-only choices), and insufficient funds refusal.
- Expected Result: Silent pocket transfers and credit-bill repayments can be logged accurately in one short sentence via `Tulis transaksi`.

## Phase 4: Full Verification, Review, and Delivery
- [x] 4.1 Run Flyway `V1`–`V60` on disposable PostgreSQL 16 and execute the full backend `pytest` suite (reporting exact pass/fail/skip counts), `openspec validate --all --strict`, and `git diff --check`, recording results in `verification.md`.
  - Evidence: `openspec/changes/add-source-pocket-quick-options-bibit-and-capture-verbs/verification.md`.
- [x] 4.2 Perform change review, present verification proof for owner acceptance, archive the OpenSpec change, and push branch `feat/source-pocket-quick-options-and-bibit-capture` (never approving or merging).
  - Evidence: Clean `git status`, archived change under `openspec/changes/archive/`, pushed branch reported to owner.
- Expected Result: Verified, archived Batch 1A backend branch ready for owner review and merge.
