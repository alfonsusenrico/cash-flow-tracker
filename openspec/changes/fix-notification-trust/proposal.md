# Proposal: Trustworthy Notification Outcomes and Visible Held Notifications

> Approved by owner: 2026-12-29

## Why
A notification from a bank or wallet can end in the wrong place without anyone seeing it:
1. **Settled payments are discarded.** Any "OTP", "gagal" or "pending" in the text makes the server ignore the notification before it checks whether the payment settled. A payment with the usual "Jangan berikan PIN/OTP" footer, a refund that names the failed order, and a payment to a merchant called "Apotek Pending Sari" are answered `ignored` and never stored.
2. **Failed payments are read as settled.** "tidak berhasil" and "was not successful" contain "berhasil" and "successful", so a failure notice becomes an expense.
3. **Nothing says so.** Under plain uvicorn no application logging is configured, so the line "Notification ignored package=… reason=…" is dropped in production. The worker's catch-all does not say what failed.
4. **Held notifications are invisible on the web.** Tinjau reads transactions only, so a notification waiting in `needs_review`, `needs_confirmation` or `failed` never appears there or in the badge.

## Expected Outcome
- A settled payment with a security footer, and a settled refund that names the failed order, are processed like any other settled notification.
- Contradictory wording around a proven settlement is read by the model, or waits in Tinjau without the model. It is never discarded.
- A failure notice in either language never becomes a transaction or a candidate.
- A message that delivers a one-time code is never stored.
- The API's own log lines, with their level, reach the container log once each and carry no notification content.
- Tinjau lists every held notification with its reason and actions, and the badge counts the ones that need the owner.

## What Changes
- Shared wording rules for security reminders, one-time codes, negated success and refunds, used by the parser and the fact collector.
- Application logging configured once at startup, and the exception type in the worker's catch-all.
- `GET /api/review/queue` gains `held`, and `GET /api/review/summary` counts held notifications that need the owner.
- `POST /api/ingest/notifications/{event_id}/dismiss` closes a held notification without recording anything.
- Tinjau gains the folders "Belum dicatat" (needs an answer) and "Diulang otomatis" (optional), using the existing retry, resolve and confirmation endpoints.

## Non-goals
- No database migration, prompt, model or Android change. Differences with the phone's own rules are reported to the owner.
- No undo for a dismissal: the undo record's allowed kinds are fixed by a database check.
- No reprocessing of notifications that were already discarded. They were never stored.
- No production access. Verification is local and uses synthetic data.

## Capabilities

### New Capabilities
- `application-logging`: where the API's own log lines go, and what they may contain.

### Modified Capabilities
- `notification-filtering`: noise wording is weighed against proof of settlement, and negated success is a failure.
- `ai-notification-processing`: a settled refund stays settled when it names the failed order.
- `notification-ingestion`: a held notification can be dismissed.
- `review-queue`: held notifications in the summary, queue and Tinjau.
- `notification-test-session`: a test session does not store a one-time code either.
- `beranda-cycle-summary`: held notifications are one row under "Perlu tindakan".
- `transaction-ledger-management`: the ledger's waiting filter equals the badge without held notifications.

The project capabilities in `AGENTS.md` do not change. The existing `money`, `personal-data`, `background-jobs`, `api-consumers` and `llm` standards apply.

## Impact
- **Backend:** `notification_wording.py` and `held_notifications.py` (new), `notification_evidence.py`, `notification_parser.py`, `notification_processing.py`, `routers/ingest.py`, `routers/review.py`, `app/core/log_setup.py` (new), `main.py`, `errors.py` and the message catalogues.
- **Web:** `components/review`, `components/beranda/TodoSection.tsx`, `lib/triage.ts`, `lib/review.ts` and the message catalogues.
- **API consumers:** additive. `attention` in the review summary now includes held notifications. The phone does not read it.
- **Rollback:** a code revert. A dismissed notification stays `ignored`, a state every version already knows.
