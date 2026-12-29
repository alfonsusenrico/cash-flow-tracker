# Design: Trustworthy Notification Outcomes and Visible Held Notifications

## Context
`collect_facts` decides in one pass whether a notification is ignored, a candidate or held. The hard-noise check runs before anything looks at settlement, and the settlement check is a plain word search. The parser has its own templates, which accept "Pembayaran sebesar Rp… ke …" whatever follows. Held notifications are resolved by the phone through `/api/ingest/notifications/{id}/…`.

## Goals and Non-Goals
- **Goals:** never discard a proven settlement, never settle a failure, never store a one-time code, make held notifications visible and answerable on the web, and make the log usable.
- **Non-Goals:** new parser templates, prompt changes, phone changes, a second resolution path, undo of a dismissal.

## Decisions

### D1. One module owns the wording rules
`notification_wording.py` holds the security, failure, completion and refund rules. The parser and the fact collector both call it, so the two layers cannot disagree. *Rejected:* patching each regular expression in place, because the parser and the collector already drifted that way.

### D2. A security reminder is removed before anything is judged
A reminder is a clause that tells the owner not to share a PIN, OTP, code or password, and it holds no digit. It is removed from the text the rules judge. The stored text, the quotes and the fingerprint keep the full message.

### D3. A code stays out of storage even when the reminder is removed
Any one-time-code wording left outside a reminder ignores the message, whatever else it says. When the only mention is inside a reminder, a loose code still ignores it if the reminder points at it ("kode ini") or if nothing in the text proves completion. Digits labelled as a reference, account or phone number are not a code. *Rejected:* treating leftover code wording as a conflict, because a missed code format would then be stored. The cost is that a rare settled message that discusses an OTP is ignored. A test session stores every other notification, but not a code.

### D4. Noise is a conflict only against explicit completion
A noise word is a conflict when an amount is present and explicit completion wording remains after the noise phrases, negations and conditional clauses ("jika berhasil") are removed. Weak words that also appear in requests and pending notices ("dikirim", "pengisian saldo", "top up request") do not count. So "Pembayaran Rp45.000 ke Apotek Pending Sari berhasil" is a conflict, and "Pengisian saldo Rp100.000 gagal" stays ignored. *Rejected:* recognising merchant names by position, because banks write them in too many places.

### D5. A conflict uses the existing reading path
A conflict sets the same `needs_reading` outcome as unrecognised wording: the model reads it, and without the model it is `needs_review` with `settlement_unproven`. A Bibit alert keeps its own hold, so a conflict there can never be booked as spending.

### D6. Negated success is a failure on both layers
"tidak/belum berhasil", "not successful", "unsuccessful" and the like ignore the message, except in a settled refund or beside separate proof of completion. "Pembayaran … berhasil. Cashback belum berhasil" follows D4: it is read or held, never dropped. Negated settlement verbs ("belum terkirim", "tidak terdebit") are removed before the settlement check, so they never prove one. "gagal" and "failed" follow D4, because a merchant can carry the word.

### D7. A refund is judged without its reason
The clause that names the failed order ("karena pesanan gagal", "Pembayaran … tidak berhasil") is removed before the refund rules run. The clause ends at the failure word, so "pengembalian dana karena pesanan gagal sedang diproses" stays pending. A refund that "akan masuk" is not settled.

### D8. Logging has one handler per application logger
`configure_logging()` runs first in the lifespan. It sets `app` and `api` to INFO and gives them one stderr handler with the time, level and name. It adds no handler when one already handles the logger, so a restart of the lifespan or a host configuration never doubles a line. The root logger and uvicorn's loggers stay as they are, so the HTTP client's request lines stay off. *Rejected:* `basicConfig` on the root, because it would enable third-party INFO lines that hold URLs.

### D9. The package name in the log is checked first
The package name comes from the client. It is logged only when it has the form of an Android package name, else as `invalid`, so the newly visible line cannot carry text or line breaks.

### D10. Held notifications reuse the phone's endpoints
`GET /api/review/queue` returns `held`: event id, state, app, time, captured text, known amount and direction, reason code, whether it retries by itself, the open question as the phone receives it, and the actions the endpoints would accept. The web calls retry, resolve, confirm-mapping, confirm-sender and confirm-source-pocket. Resolve is not offered while a Jago source pocket is required, because the endpoint refuses it, nor for a broker trade, because it would book the share price as the amount.

### D11. Dismiss is a new state change, not a new state
`POST /api/ingest/notifications/{event_id}/dismiss` sets `ignored` with `owner_dismissed`, closes the open question and ends retries. It works only on held events without a ledger row, and a repeat returns the same result. The web asks for confirmation first, because a dismissal has no undo. *Rejected:* an undo token, because `review_actions.kind` has a database check and this change has no migration.

### D12. An event that retries by itself does not count
The worker's own retry rule becomes one shared SQL condition. The queue uses it to mark a `failed` event as waiting. Waiting events are in the optional folder "Diulang otomatis" and outside `attention`. An event the worker will not pick up, because its attempts or 48 hours ran out or because AI is unavailable, needs the owner.

### D13. Report figures keep counting ledger rows
The held count is added in the review routes, not in `review_counts`. The monthly report, Beranda's figures and the ledger's `waiting=true` list ledger rows, and a held notification is not one. The summary returns `held` so a client can subtract it.

### D14. The reason is written by the web catalogue
The server sends the reason code. The web uses its `errors` text for that code, its own text for codes that only a held event has, and one general sentence for an unknown code. While balances are hidden the captured text is hidden too, because it holds amounts.

## Data, API and Failure Behaviour
- No schema change. `owner_dismissed` is a new value in the free-text `error_code`.
- A held list is limited to the newest 200 events. The counts cover all of them.
- A stale answer gets the endpoints' existing 409, which Tinjau shows as text while the item stays.
- Dismissing while the worker processes the event answers 409.

## Risks
- **A failure notice that also claims completion** reaches the model as a conflict. The model reading needs quotes and confidence, and otherwise the event waits.
- **More events in Tinjau after the release,** because existing held events become visible. The start-up pass first moves those the current rules ignore.
