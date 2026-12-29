# notification-filtering Specification

## Purpose
Reject non-financial notifications while retaining supported bank and pocket movement notifications.

## Requirements

### Requirement: Backend Rejection of Non-Financial Payloads
The backend ingestion endpoint (`POST /api/ingest/notifications`) SHALL classify each notification from a supported package before it can reach the ledger or the review queue, and SHALL answer ignored notifications with status `ignored`.

#### Scenario: Non-financial or noise event payloads are acknowledged without database storage
- **GIVEN** an ingestion request to `POST /api/ingest/notifications` for a notification that the rules classify as `ignored`
- **WHEN** the request is processed
- **THEN** the API SHALL NOT insert the event into the `notification_events` table
- **AND** the API SHALL NOT create any ledger transaction
- **AND** the item result SHALL report status `ignored`.

#### Scenario: Settled payment mentioning cashback is recorded
- **GIVEN** a GoPay notification "Pembayaran berhasil. Kamu baru aja bayar Rp45.000 ke Kedai Contoh pake GoPay. Dapat cashback!"
- **WHEN** it is ingested
- **THEN** it SHALL NOT be classified as `ignored`
- **AND** it SHALL be processed as an expense of Rp 45.000.

#### Scenario: Promotional message with a bonus offer is ignored
- **GIVEN** a Jago notification "Pay with Jago and get up to 30K BONUS before it's too late"
- **WHEN** it is ingested
- **THEN** the response SHALL report `ignored`
- **AND** no notification event and no transaction SHALL be stored.

#### Scenario: Foreign-currency promotion is ignored rather than reviewed
- **GIVEN** a notification "Get up to $6.000 CREDIT BONUS with Digital Pro Card!"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`, not `needs_review` with `unsupported_currency`.

#### Scenario: Market news with headline figures is ignored
- **GIVEN** a Stockbit notification "IHSG naik +1,12%, Emiten Contoh dapat komitmen investasi US$555 Juta" or "OJK mengenakan denda Rp1,5 T dan Rp500 M"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

#### Scenario: Payment instruction with a deadline is ignored
- **GIVEN** a GoPay notification "Transfer Rp350.000 ke BCA Virtual Account sebelum 11 Oct 2026, 22:55"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

#### Scenario: In-progress transfer is ignored
- **GIVEN** a GoPay notification "Kami lagi memproses pengiriman Rp350.000 ke Tabungan Contoh"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

#### Scenario: Card authorisation request is ignored
- **GIVEN** a Jago notification "MERCHANT_CONTOH is requesting USD 0. Please confirm or reject"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

#### Scenario: Amount-less spending summary is ignored
- **GIVEN** a notification "You spent on 3 categories in September. Learn more"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`, not `needs_review` with `missing_amount`.

#### Scenario: Settled foreign-currency payment is still reviewed
- **GIVEN** a Jago notification "You've paid USD 10.00 using your debit card"
- **WHEN** it is ingested
- **THEN** it SHALL NOT be `ignored`
- **AND** it SHALL be held as `needs_review` with `unsupported_currency`.

#### Scenario: Existing noise in the review queue is cleared
- **GIVEN** a stored notification event in `needs_review` with no linked transaction, whose text the current rules classify as `ignored`
- **WHEN** the backend starts
- **THEN** the event SHALL move to `ignored`
- **AND** events in any other state, or with a linked transaction, SHALL NOT change.

### Requirement: Bank Jago Pocket Movement Notifications
The mobile companion app and the backend notification ingestion pipeline SHALL recognize and parse all Bank Jago pocket transfer notifications (both single-pocket and dual-pocket syntax) as internal financial transfers.

#### Scenario: Single-pocket movement out of a pocket
- **GIVEN** a Bank Jago notification with text "You've moved Rp500.000 out of your My Emergency Fund Pocket."
- **WHEN** evaluated by the whitelist parser
- **THEN** it SHALL be recognized as a verified financial transaction with `event_class = "transfer"`, `expected_amount = 500000`, `expected_direction = "internal"`, and `source_pocket = "My Emergency Fund"`
- **AND** the destination SHALL default to the main account balance ("Kantong Utama").

#### Scenario: Single-pocket movement into a pocket
- **GIVEN** a Bank Jago notification with text "You've moved Rp500.000 into your Tabungan Pocket."
- **WHEN** evaluated by the whitelist parser
- **THEN** it SHALL be recognized as a verified financial transaction with `event_class = "transfer"`, `expected_amount = 500000`, `expected_direction = "internal"`, and `target_pocket = "Tabungan"`
- **AND** the source SHALL default to the main account balance ("Kantong Utama").

#### Scenario: Dual-pocket movement between two pockets
- **GIVEN** a Bank Jago notification with text "Rp500.000 has been moved from your Main Pocket Pocket to your GoPay Tabungan Pocket."
- **WHEN** evaluated by the whitelist parser
- **THEN** it SHALL be recognized as a verified financial transaction with `event_class = "transfer"`, `expected_amount = 500000`, `expected_direction = "internal"`, `source_pocket = "Main Pocket"`, and `target_pocket = "GoPay Tabungan"`.

### Requirement: Recognised Transaction Definition
A notification SHALL be a **recognised transaction** when either a known institution transaction template matches with an amount, or the text contains exactly one Rupiah amount, settlement wording and a resolvable direction.

#### Scenario: Unknown template with settlement evidence
- **GIVEN** a notification from a supported package that matches no institution template but quotes exactly one Rupiah amount, says the payment succeeded and names its direction
- **WHEN** it is ingested
- **THEN** it SHALL be treated as a recognised transaction and SHALL NOT be classified as `ignored`.

### Requirement: Hard-Noise Notifications Are Ignored
The backend SHALL classify a notification as `ignored`, without storing it and without creating a ledger transaction, when it contains hard-noise wording and does not otherwise prove a completed transaction. Hard noise is a one-time or verification code, failure, pending or in-progress processing, a future transfer, a card authorisation request awaiting confirmation, or a payment instruction with a deadline.

#### Scenario: Failed payment
- **GIVEN** a notification "Pembayaran Rp25.000 ke Toko Contoh gagal"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored` and no notification event or transaction SHALL be stored.

#### Scenario: Failed or pending top-up
- **WHEN** "Pengisian saldo Rp100.000 gagal" or "Pembayaran Rp45.000 sedang diproses. Kami kabari jika berhasil" is ingested
- **THEN** it SHALL be `ignored` and SHALL NOT be read by the model.

### Requirement: Promotional Wording Without a Transaction Is Ignored
The backend SHALL classify a notification as `ignored` when it is not a recognised transaction and either contains promotional or market-information wording (including dividend, yield, issuer, or commodity news) or is an unsettled commentary alert from Stockbit, before foreign-currency review checks run. Promotional wording SHALL NOT, on its own, cause a recognised transaction to be ignored.

#### Scenario: Top-up promotion
- **GIVEN** a notification "Top up sekarang dan dapatkan bonus Rp10.000!"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

#### Scenario: Stockbit dividend or commodity news with US dollar figures is ignored
- **GIVEN** a Stockbit notification "Emiten Contoh: Dividen Interim Yield 8,5% senilai US$120 juta, setara Rp450/saham" or "Komoditas Sell Off: Harga turun ke US$9.200/ton"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`, not `needs_review` with `unsupported_currency`.

#### Scenario: Real Stockbit trade match and RDN deposit still record
- **GIVEN** a Stockbit notification "Pembelian 2 lot ABCD match di harga Rp4.500" or "Deposit Berhasil: Dana kamu senilai Rp500.000 sudah dapat digunakan"
- **WHEN** it is ingested
- **THEN** it SHALL NOT be `ignored` and SHALL process normally.

#### Scenario: Settled foreign-currency bank payment still routes to review
- **GIVEN** a Bank Jago notification "You've paid USD 10.00 using your debit card"
- **WHEN** it is ingested
- **THEN** it SHALL NOT be `ignored` and SHALL remain `needs_review` with `unsupported_currency`.

### Requirement: Headline Figures Without a Transaction Are Ignored
The backend SHALL classify a notification as `ignored` when every Rupiah figure in it is a headline figure written with a magnitude word (for example thousand, million, billion or trillion) and it is not a recognised transaction.

#### Scenario: Earnings headline
- **GIVEN** a notification "Laba Emiten Contoh naik menjadi Rp2,1 triliun"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

### Requirement: Amount-Less Notifications Are Ignored
The backend SHALL classify a notification as `ignored` when it contains no monetary amount in any currency and it is not a recognised transaction.

#### Scenario: Account notice without an amount
- **GIVEN** a notification "Rekening kamu sudah aktif. Selamat bertransaksi"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored`.

### Requirement: Remaining Notifications Pass the Evidence Checks
Notifications that are not ignored SHALL continue through the existing evidence checks, which may hold them for review: unsupported currency, ambiguous amount, unproven settlement, and conflicting mobile hints.

#### Scenario: Settled payment reaches the evidence checks
- **GIVEN** a settled payment notification with one Rupiah amount
- **WHEN** it is ingested
- **THEN** it SHALL NOT be `ignored` and its amount and settlement SHALL be checked before any ledger effect.

### Requirement: Security Reminders Are Not Evidence
A clause that tells the owner not to share a PIN, OTP, code or password SHALL NOT count as noise and SHALL NOT count as evidence about the transaction. The stored notification text SHALL keep it.

#### Scenario: Settled payment with a security footer
- **WHEN** GoPay reports "Pembayaran Rp45.000 ke Kedai Contoh berhasil. Jangan berikan PIN/OTP ke siapa pun"
- **THEN** it SHALL be processed as a settled expense of Rp 45.000

### Requirement: One-Time Codes Are Never Stored
A message that delivers a one-time code SHALL be `ignored` and SHALL NOT be stored, whatever settlement wording or security reminder it also contains.

#### Scenario: Code with an amount
- **WHEN** "Kode OTP 123456 untuk transaksi Rp50.000. Jangan berikan ke siapa pun" is ingested
- **THEN** the result SHALL be `ignored` and no notification event SHALL be stored

#### Scenario: Code named only by its reminder
- **WHEN** "Gunakan 123456 untuk transaksi Rp50.000. Jangan berikan OTP ini ke siapa pun" is ingested
- **THEN** the result SHALL be `ignored` and no notification event SHALL be stored

#### Scenario: Reference number beside a reminder
- **WHEN** "Pembayaran Rp45.000 ke Kedai Contoh berhasil. Ref: 12345678. Jangan berikan PIN/OTP ke siapa pun" is ingested
- **THEN** it SHALL be processed as a settled expense

### Requirement: Noise Against a Proven Settlement Is a Conflict
When text with an amount explicitly says that the transaction completed and also contains another hard-noise word, the backend SHALL NOT discard it and SHALL NOT record it from the fixed rules. The model SHALL read it under the same acceptance rules as unrecognised wording. When the model is unavailable the event SHALL be `needs_review`.

#### Scenario: Merchant name with a noise word
- **WHEN** "Pembayaran Rp45.000 ke Apotek Pending Sari berhasil" is ingested and the model is available
- **THEN** the event SHALL be stored and queued for a model reading, with no ledger row yet

#### Scenario: Conflict without the model
- **WHEN** the same notification is ingested while the model is unavailable
- **THEN** the event SHALL be `needs_review` and no ledger row SHALL be written

### Requirement: Negated Success Is a Failure Notice
Negated success wording, in Indonesian or English, SHALL be read as a failure notice by the parser and by fact collection. The notification SHALL be `ignored`, never settled and never a candidate, unless it reports a settled refund or separately proves a completed transaction, which SHALL be read or held as a conflict. A negated settlement verb SHALL NOT prove settlement.

#### Scenario: Negated success in both languages
- **WHEN** a payment notice says "tidak berhasil", "belum berhasil", "was not successful" or "unsuccessful"
- **THEN** the parser SHALL report no transaction, the result SHALL be `ignored`, and nothing SHALL be stored

#### Scenario: Settled payment beside a separate failure
- **WHEN** a notification reads "Pembayaran Rp45.000 ke Kedai Contoh berhasil. Cashback belum berhasil ditambahkan."
- **THEN** it is not ignored, and it is read by the model or held for review before anything is recorded

#### Scenario: Negated settlement verb
- **WHEN** "Transfer Rp50.000 ke Raka Contoh belum terkirim" is ingested
- **THEN** it SHALL NOT be recorded from the fixed rules
