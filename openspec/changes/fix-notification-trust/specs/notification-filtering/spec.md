## MODIFIED Requirements

### Requirement: Hard-Noise Notifications Are Ignored
The backend SHALL classify a notification as `ignored`, without storing it and without creating a ledger transaction, when it contains hard-noise wording and does not otherwise prove a completed transaction. Hard noise is a one-time or verification code, failure, pending or in-progress processing, a future transfer, a card authorisation request awaiting confirmation, or a payment instruction with a deadline.

#### Scenario: Failed payment
- **GIVEN** a notification "Pembayaran Rp25.000 ke Toko Contoh gagal"
- **WHEN** it is ingested
- **THEN** it SHALL be `ignored` and no notification event or transaction SHALL be stored.

#### Scenario: Failed or pending top-up
- **WHEN** "Pengisian saldo Rp100.000 gagal" or "Pembayaran Rp45.000 sedang diproses. Kami kabari jika berhasil" is ingested
- **THEN** it SHALL be `ignored` and SHALL NOT be read by the model.

## ADDED Requirements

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
