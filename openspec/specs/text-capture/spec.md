# text-capture Specification

## Purpose
Record transactions the owner types as one short Indonesian sentence on the phone, asking only for details that cannot be worked out.

## Requirements

### Requirement: Deterministic Money Facts
The backend SHALL take the amount and kind of a typed capture only from deterministic parsing of the text. The model SHALL NOT set an amount. Exactly one money expression SHALL be required for an amount. The date and time SHALL come from deterministic parsing, the checked model fallback or the owner's answer, as the time requirements below state.

#### Scenario: Indonesian shorthand amounts
- **WHEN** the text is "bayar parkir ptc 10rb", "kopi 25k", "servis motor 1,5jt" or "beli bensin Rp20.000"
- **THEN** the parsed amounts SHALL be 10.000, 25.000, 1.500.000 and 20.000.

#### Scenario: Missing or several amounts are asked
- **WHEN** the text is "bayar parkir" or "parkir 10rb dan kopi 25rb"
- **THEN** no transaction SHALL be recorded
- **AND** the response SHALL be `needs_detail` asking for the amount, or asking to send the items separately.

#### Scenario: Yesterday
- **WHEN** the text is "kemarin makan bakso 20rb" sent on 29 Oct
- **THEN** the transaction date SHALL be 28 Oct in Asia/Jakarta.

### Requirement: Confident Captures Are Recorded
`POST /api/capture/text` SHALL record the transaction immediately when the amount, kind, account and classification are certain. Classification is certain from owner merchant memory, or from a model confidence at or above the configured threshold (default 0.8). The recorded row SHALL have `source = capture`, an informative description, and `review_status = reviewed`.

#### Scenario: Known merchant from memory
- **GIVEN** the owner earlier recorded "parkir ptc" as Parkir / Transportasi / Kebutuhan, paid with Tunai
- **WHEN** the owner types "bayar parkir ptc 10rb"
- **THEN** a Rp 10.000 expense on Tunai SHALL be recorded with that classification, `classified_by = rule`, and no model call.

#### Scenario: New merchant with a confident model
- **GIVEN** no memory for "es teh manis" and an explicit "tunai" in the text
- **WHEN** the model returns a category and pillar with confidence 0.9
- **THEN** the expense SHALL be recorded with `classified_by = ai`.

### Requirement: Targeted Follow-up Questions
When a capture is not certain, the response SHALL be `needs_detail` with exactly one question for the first missing field, in this order: amount, time, kind, account, then category with pillar. `POST /api/capture/{id}/answer` SHALL validate the answer and either record or ask the next question. Answers SHALL be idempotent per reply id, and a stale question SHALL return 409 `stale_capture_question`.

#### Scenario: Unknown account is asked
- **GIVEN** no account mention, no memory and no clear history for "beli pulsa 50rb"
- **WHEN** the owner sends it
- **THEN** the question SHALL be "Dari rekening mana?" with up to 6 liquid accounts, most recently used first
- **AND** answering with GoPay SHALL record the expense on GoPay with `classified_by = owner` for the parts the owner answered.

#### Scenario: Provider unavailable
- **WHEN** the model cannot be reached
- **THEN** the capture SHALL ask for the category with up to 5 ranked category chips instead of guessing.

#### Scenario: Time is asked after the amount
- **GIVEN** a client that answers time questions
- **WHEN** the owner sends "parkir ptc jam 2" at 10:00
- **THEN** the first question SHALL be the amount, and after "10rb" the next question SHALL be the time.

### Requirement: Own-Account Transfers From Text
Text describing a transfer between the owner's accounts SHALL be recorded as one bilateral movement with equal legs, never as spending or income. Examples are "tarik tunai", "setor tunai", "pindah … ke …" and "isi saldo … ke …". "tarik tunai" SHALL use the Cash account as target.

#### Scenario: Cash withdrawal
- **GIVEN** the owner usually withdraws from BCA Harian
- **WHEN** the owner types "tarik tunai 200rb"
- **THEN** a Rp 200.000 movement BCA Harian → Tunai SHALL be recorded, and neither leg SHALL count as spending.

### Requirement: Undo Window
A recorded capture SHALL be undoable through `POST /api/capture/{id}/undo` for 10 seconds after recording, plus 5 seconds of network grace, provided the transaction has not changed. Undo SHALL remove the created rows and restore balances. After the window the response SHALL be 409 `undo_expired`.

#### Scenario: Undo within the window
- **WHEN** the owner presses "Batalkan" 4 seconds after a capture was recorded
- **THEN** the transaction SHALL be deleted, the capture SHALL be `undone`, and balances SHALL be as before.

#### Scenario: Undo too late or after an edit
- **WHEN** undo arrives 20 seconds later, or after the owner edited the transaction
- **THEN** the response SHALL be 409 and nothing SHALL change.

### Requirement: Captures Teach Memory
A recorded capture SHALL append one classification feedback row of kind `capture`, with the local weekday and hour, amount, account and key. It SHALL also upsert merchant memory: as `owner` when the owner answered a question or named the merchant, otherwise as `ai`.

#### Scenario: Second capture needs no questions
- **GIVEN** the owner answered "Dari rekening mana?" with Tunai for "parkir ptc"
- **WHEN** "parkir ptc 10rb" is typed again
- **THEN** it SHALL be recorded without a question.

### Requirement: Capture Input Boundaries
The capture endpoints SHALL accept only the owner's own captures and SHALL bound the text to 1–200 characters. They SHALL be idempotent on the client capture id. Logs SHALL hold ids, status and reason codes only, never the text or amounts.

#### Scenario: Repeated submission
- **WHEN** the phone resends the same capture id after a timeout
- **THEN** the response SHALL describe the same capture, and no second transaction SHALL exist.

#### Scenario: Invalid or foreign requests
- **WHEN** the text is empty or longer than 200 characters, or the capture belongs to another user
- **THEN** the response SHALL be 422 or 404, and nothing SHALL change.

### Requirement: History-Based Capture Suggestions
`GET /api/capture/suggestions` SHALL return at most 6 suggestions built only from the owner's own captures and reviewed manual or capture transactions of the last 90 days. They SHALL be ranked by time-of-day and weekday fit, frequency and recency, with no model call. Each suggestion SHALL carry a prefill `text`, `label`, `amount`, category, account and `reason`.

#### Scenario: Morning parking habit
- **GIVEN** the owner recorded "parkir ptc 10rb" at about 08:00 on five weekdays in the last month
- **WHEN** suggestions are requested on a weekday at 08:30
- **THEN** the first suggestion SHALL be "parkir ptc 10rb" with amount 10.000 and reason "biasanya jam segini".

#### Scenario: Bank-notified spending is not suggested
- **GIVEN** frequent café payments recorded only from bank notifications
- **WHEN** suggestions are requested
- **THEN** none of those payments SHALL appear.

#### Scenario: No history
- **WHEN** a new owner requests suggestions
- **THEN** the list SHALL be empty.

#### Scenario: Invalid or foreign requests
- **WHEN** `device_time` has no offset or the request is unauthenticated
- **THEN** the response SHALL be 422 or 401, and no other owner's history SHALL ever be used.

### Requirement: Capture Time Reading
The backend SHALL read common Indonesian and English time words of a capture in the configured time zone: clock times, parts of the day, offsets such as "2 jam lalu", relative days, weekdays and explicit dates, alone or combined. A 12-hour time SHALL resolve to the most recent plausible past reading, and a reading SHALL never be after the device time. Text without time words SHALL keep the device time.

#### Scenario: The owner's afternoon parking
- **WHEN** "bayar parkir di ptc tadi jam 2 10rb" is sent at 15:00
- **THEN** the transaction SHALL be recorded at 14:00 the same day, not 02:00.

#### Scenario: Most recent past reading after midnight
- **WHEN** "parkir jam 2" is sent at 01:00
- **THEN** the reading SHALL be 14:00 the previous day, because 02:00 today is still ahead.

#### Scenario: A night owl
- **WHEN** "parkir jam 2" is sent at 03:00
- **THEN** the reading SHALL be 02:00 today.

#### Scenario: Parts of the day and named days
- **WHEN** "jam 7 malam" is sent at 21:00, "kemarin sore" at 09:00, "kemarin jam 2" at 09:00 or "sabtu kemarin" on a Monday at 15:00
- **THEN** the readings SHALL be 19:00 today, 16:00 yesterday, 14:00 yesterday and the previous Saturday at 15:00.

#### Scenario: Night after midnight
- **WHEN** "jam 11 malam" is sent at 00:30, or "kemarin jam 1 malam" at 09:00
- **THEN** the readings SHALL be 23:00 yesterday and 01:00 today.

#### Scenario: A stated date with a time
- **WHEN** "3/10 jam 14.30 makan 20rb" is sent on 2 Nov
- **THEN** the transaction SHALL be recorded on 3 Oct at 14:30 and the amount SHALL be 20.000.

#### Scenario: Words that are not times
- **WHEN** the text is "makan siang 30rb", "beli jam tangan 150rb" or "parkir 2 jam 10rb"
- **THEN** the device time SHALL be kept, the amount SHALL be read as before, and "makan siang" SHALL stay in the description.

### Requirement: Ambiguous Times Are Asked
When the reading cannot choose without guessing, the capture SHALL ask a `time` question instead of recording: two plausible readings of a named day, a reading more than 12 hours old when another exists, "minggu lalu" or "bulan lalu" without a day, conflicting time words, or a stated time after the device time. Impossible or future explicit dates and two different named days SHALL stay 422 `invalid_capture_date`.

#### Scenario: Ambiguous morning
- **WHEN** "parkir jam 2" is sent at 10:00
- **THEN** the question SHALL be "Jam berapa?" with the chips "Hari ini 02.00" and "Kemarin 14.00", and nothing SHALL be recorded.

#### Scenario: Named day with two plausible hours
- **WHEN** "kemarin jam 8 makan 20rb" is sent at 09:00
- **THEN** the question SHALL offer "Kemarin 20.00" and "Kemarin 08.00".

#### Scenario: Last week
- **WHEN** "minggu lalu bensin 50rb" is sent
- **THEN** the question SHALL be "Hari apa?" with the days of the previous calendar week as chips.

### Requirement: Time Question Answers
A `time` question SHALL offer up to 7 chips and a free-text answer. A chip SHALL record its moment. A typed answer SHALL be read by the same rules together with the open phrase, then alone. An answer that does not resolve to one moment, names a later day or lies after the device time SHALL be 422 `invalid_capture_answer`, and nothing SHALL change.

#### Scenario: Chip answer
- **GIVEN** the question for "parkir ptc jam 2 10rb" sent at 10:00
- **WHEN** the owner picks "Kemarin 14.00"
- **THEN** the expense SHALL be recorded at 14:00 yesterday with time basis `owner`.

#### Scenario: Typed answer with the open phrase
- **GIVEN** the question for "kemarin jam 8 parkir ptc 10rb"
- **WHEN** the owner types "malam"
- **THEN** the expense SHALL be recorded at 20:00 yesterday.

#### Scenario: Unusable answers
- **WHEN** the answer is "entahlah", "besok jam 8", an account id or an unknown chip
- **THEN** the response SHALL be 422 and the question SHALL stay open.

### Requirement: Model Time Fallback
Only for a time phrase the parser flags but cannot place, such as "abis maghrib", the model SHALL propose a local datetime, the exact span and a confidence, even when memory classifies the capture. The backend SHALL use it only when the span is the owner's words containing the phrase, it is not after the device time, it is on the parsed or stated day when there is one and otherwise within 31 days, and the confidence reaches the capture threshold.

#### Scenario: Accepted model time
- **GIVEN** memory for "parkir ptc"
- **WHEN** "parkir ptc abis maghrib 10rb" is sent at 20:00 and the model returns "abis maghrib", 18:15 today and confidence 0.9
- **THEN** the expense SHALL be recorded at 18:15 with time basis `model`, evidence "abis maghrib", amount 10.000 and `classified_by = rule`.

#### Scenario: Rejected model time is asked
- **WHEN** the model's time is after the device time, older than 31 days without a stated date, on another day than the parsed one, or its span is not in the text
- **THEN** the capture SHALL ask the `time` question and record nothing until it is answered.

#### Scenario: Low confidence is only a suggestion
- **WHEN** the model returns 18:15 with confidence 0.5
- **THEN** the `time` question SHALL offer "Hari ini 18.15" as its first chip.

#### Scenario: Model unavailable
- **WHEN** the model cannot be reached for "parkir ptc abis maghrib 10rb"
- **THEN** the capture SHALL ask the `time` question.

### Requirement: Time Questions Need a Declaring Client
`POST /api/capture/text` SHALL accept an optional `question_types` listing the question types the client answers. Without it the client SHALL be treated as answering only amount, kind, account and category, and a time the reading cannot decide SHALL be recorded at the device time, or on the named day at the device's time of day. Unknown types SHALL be 422 `invalid_question_types`.

#### Scenario: Older phone
- **WHEN** a client without `question_types` sends "parkir ptc jam 2 10rb" at 10:00
- **THEN** the expense SHALL be recorded at 10:00 with time basis `device_time`, and no `time` question SHALL be asked.

#### Scenario: Unknown question type
- **WHEN** `question_types` holds "photo"
- **THEN** the response SHALL be 422 and nothing SHALL be stored.

### Requirement: Capture Time Basis
A recorded capture SHALL store its time basis (`device_time`, `parsed`, `model` or `owner`) and, for `parsed` and `model`, the owner's words it was read from, on every row it creates. The capture summary SHALL show the moment, the basis, the evidence and a label such as "Hari ini 14.00", with no date while the time is asked. Rows from other sources SHALL keep a NULL basis and their own dates.

#### Scenario: Summary shows the reading
- **WHEN** "bayar parkir di ptc tadi jam 2 10rb" is recorded
- **THEN** the summary SHALL show "Hari ini 14.00", basis `parsed` and evidence "tadi jam 2", and the transaction SHALL carry the same basis and evidence.

#### Scenario: Both movement legs
- **WHEN** "tarik tunai 200rb dari bca harian kemarin jam 2" is recorded
- **THEN** both legs SHALL be at 14:00 yesterday with basis `parsed`.

#### Scenario: Owner edits the date
- **WHEN** the owner changes the date of a parsed capture row
- **THEN** its basis SHALL become `owner` and its evidence SHALL be cleared, while an edit of only the notes SHALL leave both unchanged.

#### Scenario: Notifications keep their post time
- **WHEN** a notification "You've paid Rp125.000 to Parkir Kemarin Jam 2" is recorded
- **THEN** the transaction date SHALL be the notification's post time and its time basis SHALL be NULL.

### Requirement: Capture Parse Preview
`POST /api/capture/parse` SHALL return the deterministic reading of a typed capture: amount, problems, kind, description, time with its phrase and options, an account hint resolved to one of the owner's accounts, and a category hint from the owner's merchant memory only. It SHALL write nothing, SHALL call no model, SHALL be owner-scoped, and SHALL apply the capture text bounds.

#### Scenario: Preview of a short expense
- **GIVEN** device time 2026-11-02 10:00 in Asia/Jakarta and an owner whose memory maps "parkir" to Transportasi (need)
- **WHEN** the owner previews "parkir 5rb jam 2"
- **THEN** the preview SHALL have amount 5.000, description "Parkir", time 14:00 with phrase "jam 2", and category hint Transportasi with pillar need

#### Scenario: Missing amount
- **WHEN** the owner previews "bayar parkir"
- **THEN** the amount SHALL be `null` and `problems` SHALL contain `missing_amount`

#### Scenario: Preview writes nothing and asks no model
- **WHEN** the owner previews any text
- **THEN** no capture, transaction, merchant memory, feedback or notification row SHALL be created or changed, and the model provider SHALL NOT be called

#### Scenario: Another owner's memory and accounts
- **GIVEN** only another owner has the account "Dompet Digital" and a memory for "parkir"
- **WHEN** this owner previews "parkir 5rb pakai dompet digital"
- **THEN** the account hint and the category hint SHALL be `null`

#### Scenario: Bounds and rate limit
- **WHEN** the text is empty or longer than 200 characters, or the owner sends more than 120 previews in 60 seconds
- **THEN** the response SHALL be 422, or 429 `capture_rate_limited`, and the `/capture/text` budget SHALL be unaffected

#### Scenario: Preview logs
- **WHEN** a preview is answered
- **THEN** the logs SHALL hold the user id, the outcome and problem codes only, never the text or the amount

### Requirement: Web Catat Dialog
The web "+ Catat" action, the phone tab and the N key SHALL open one capture dialog on "Tulis transaksi", which previews the typed text through the parse endpoint, refuses text without exactly one amount, records through `POST /api/capture/text` declaring the question types it answers, asks follow-up questions inline and offers "Urungkan" within the undo window. "Isi manual" SHALL turn the same dialog into the manual form.

#### Scenario: Typing shows the reading
- **WHEN** the owner types "parkir 5rb jam 2"
- **THEN** within a second the dialog SHALL show the "Terbaca" box with −Rp 5.000 in the expense colour, Jenis Pengeluaran, the account or "ditentukan saat dicatat", and Tanggal 14.00, without recording anything

#### Scenario: Text without an amount is refused
- **WHEN** the owner types "bayar parkir"
- **THEN** "Catat" SHALL be disabled and the dialog SHALL say "Jumlah belum ada. Tulis jumlahnya, misalnya 5rb." ("No amount yet. Write the amount, for example 5k.")

#### Scenario: Recording with a follow-up question
- **GIVEN** the owner has no memory for "pulsa" and no account was named
- **WHEN** the owner records "beli pulsa 50rb"
- **THEN** the dialog SHALL ask "Dari rekening mana?" with account choices in the same dialog, and answering SHALL record the expense and close the dialog with a toast offering "Urungkan"

#### Scenario: Undo right after recording
- **WHEN** the owner presses "Urungkan" in the toast within 10 seconds
- **THEN** the capture SHALL be undone through `/capture/{id}/undo`, the row SHALL be gone, and balances SHALL be as before

#### Scenario: Retry after a network failure
- **WHEN** recording fails with a network error and the owner presses "Catat" again
- **THEN** the dialog SHALL resend the same `client_capture_id`, and at most one transaction SHALL exist

#### Scenario: Manual form fallback
- **WHEN** the owner chooses "Isi manual" after typing "parkir 5rb"
- **THEN** the same dialog SHALL show "Catat transaksi" with the amount 5.000 filled in, no second dialog SHALL open, and "Tulis kalimat" SHALL return to the sentence with "parkir 5rb" still typed

#### Scenario: Preview unavailable
- **WHEN** the parse endpoint fails or answers 429
- **THEN** the dialog SHALL say "Belum bisa membaca sekarang. Teks tetap bisa dicatat." ("Cannot read it right now. You can still record the text.") and "Catat" SHALL stay available

#### Scenario: Examples
- **WHEN** the owner chooses an example under "Contoh"
- **THEN** the field SHALL hold that sentence with focus in it, and the preview SHALL show an amount for it

#### Scenario: English interface
- **WHEN** an English account opens Catat
- **THEN** the dialog SHALL read "Write a transaction", its examples SHALL be English sentences the parser reads, and no untranslated notice or `lang="id"` region SHALL appear

### Requirement: A Past Word After a Date Qualifies It
A past word ("kemarin", "kmrn", "kemaren", "kmarin", "yesterday" or "lalu", optionally after "yang" or "yg") right after an explicit day number or day-and-month date SHALL be read as part of that date, not as a second day. The date SHALL resolve as it does without the word. A past word elsewhere in the text SHALL keep its own meaning.

#### Scenario: The owner's SPayLater purchase
- **WHEN** "tgl 11 kemarin, beli pedigree spaylater kredit 47619" is sent on 13 November
- **THEN** the reading SHALL be 11 November, the amount 47.619 and the kind expense

#### Scenario: Other spellings
- **WHEN** "tanggal 11 kmrn", "tgl 20 kemarin" or "11 november kemarin" is sent on 13 November
- **THEN** the readings SHALL be 11 November, 20 October and 11 November

#### Scenario: Two different days are still refused
- **WHEN** "kemarin tgl 11 beli" or "tgl 11 beli kemarin" is sent on 13 November
- **THEN** the capture SHALL be refused as naming several dates, as before

### Requirement: Item Groups of Captures
Each recorded capture SHALL belong to an item group that names what was paid for. A phrase SHALL keep the group it was first recorded with; a new phrase SHALL take its first meaningful word when the owner has captures in that group, otherwise the group the model names from the owner's groups or from the text, otherwise its first word.

#### Scenario: A new parking place
- **GIVEN** recorded captures "parkir ptc 10rb cash" and "parkir k24 2rb cash"
- **WHEN** the owner sends "parkir lenmarc 5rb"
- **THEN** its item group SHALL be "parkir" without asking the model for the group

#### Scenario: Different wording for the same item
- **GIVEN** the item group "parkir" and no group "parkiran"
- **WHEN** the owner sends "parkiran mall 5rb" and the model names "parkir"
- **THEN** its item group SHALL be "parkir" and SHALL be kept for that phrase

#### Scenario: Numbers and one-letter words are not items
- **WHEN** the phrase is "20 45 parkir ptc" or "07 55 e money"
- **THEN** its first word SHALL be "parkir" or "money"

#### Scenario: An unproven group
- **WHEN** the model names a group that is neither one of the owner's groups nor words of the text
- **THEN** the group SHALL be the phrase's first word

### Requirement: Accounts Learned by Item
When the text names no account and the exact phrase has no learned account, the account SHALL come from the item group's latest 10 recorded captures, a later correction counting twice: recorded when (agreeing + 1) / (total + 2) is at least 0.75, otherwise asked with that account preselected. An explicit mention SHALL still win.

#### Scenario: Parking is paid in cash
- **GIVEN** 6 recorded parking captures on Cash under different phrases
- **WHEN** the owner sends "parkir 10rb"
- **THEN** it SHALL be recorded on Cash without a question

#### Scenario: Mixed history asks
- **GIVEN** parking captures 3 on Cash and 2 on GoPay
- **WHEN** the owner sends "parkir 10rb"
- **THEN** the account question SHALL be asked with Cash preselected

#### Scenario: A correction counts twice
- **GIVEN** 2 parking captures on GoPay and 1 moved by the owner from GoPay to Cash
- **WHEN** the owner sends "parkir 10rb"
- **THEN** Cash SHALL be preselected

#### Scenario: A named account wins
- **GIVEN** parking captures all on Cash
- **WHEN** the owner sends "parkir 10rb gopay"
- **THEN** it SHALL be recorded on GoPay

#### Scenario: Two accounts named
- **GIVEN** a pocket "Potong Rambut" and tip captures on Cash
- **WHEN** the owner sends "cash 10rb buat tip potong rambut"
- **THEN** the account question SHALL offer Cash and Potong Rambut with Cash preselected

### Requirement: Preview Shows the Learned Account
The capture preview SHALL show the account the capture would be recorded on from the owner's habit (the phrase's memory, its history or its item group, known without the model) with "dari kebiasaan", and SHALL never call the model.

#### Scenario: Preview before sending
- **GIVEN** parking captures all on Cash
- **WHEN** the owner types "parkir 10rb"
- **THEN** the preview's account SHALL read "Cash · dari kebiasaan"

### Requirement: Bare Clock Time After a Day Word
A clock time written as `HH.MM` or `HH:MM` directly after a day word ("kemarin", "tadi", "hari ini", "semalam" or a weekday) SHALL be read as the capture's time and SHALL not be part of the description or the item.

#### Scenario: Yesterday at 20.45
- **WHEN** "kemarin 20.45 bayar parkir ptc cash 10rb" is sent on 18 Nov
- **THEN** the transaction SHALL be recorded on 17 Nov at 20:45, its phrase key SHALL be "parkir ptc", and its amount SHALL be 10.000

### Requirement: Capture Merchant Excludes Amount Token
When validating a model normalization for a typed capture, the backend SHALL strip any substring matching the capture's parsed money expression from the proposed `merchant` (and trailing amount duplicate from `description`), cleaning leftover whitespace and separators, so transaction amounts never leak into stored merchant names.

#### Scenario: Model appends parsed amount to merchant
- **GIVEN** a typed capture `"makan warung contoh 125.000 tunai"` whose parsed amount span is `"125.000"`
- **WHEN** the model returns `merchant: "Warung Contoh 125.000"` and `description: "Makan di Warung Contoh 125.000"`
- **THEN** validation SHALL normalize `merchant` to `"Warung Contoh"` and `description` to `"Makan di Warung Contoh"`

#### Scenario: Genuine number in merchant name is preserved
- **GIVEN** a typed capture `"beli obat di apotek k24 35rb tunai"` whose parsed amount span is `"35rb"`
- **WHEN** the model returns `merchant: "Apotek K24"`
- **THEN** validation SHALL preserve `merchant` as `"Apotek K24"`

### Requirement: Restoring Redacted Owner Aliases On Capture Normalisation
The backend SHALL keep sending `[SELF]`-redacted text to the capture normaliser and SHALL locally restore matched owner-alias spans in validated `description`, `merchant`, and new tag names before storing captures. Unrestorable `[SELF]` or `[UNTRUSTED_MARKER]` tokens SHALL fall back to deterministic text for `description`, `null` for `merchant`, and drop affected tags or `item_group`.

#### Scenario: Typed capture naming owner domain restores original text
- **GIVEN** an owner with alias `"rakapurnama"`
- **WHEN** the owner submits `"renew domain rakapurnama.example 150k bca"` and the model receives `"renew domain [SELF].example 150k bca"` and returns description `"Renew domain [SELF].example"` and merchant `"[SELF].example"`
- **THEN** the outbound model payload contains `"[SELF]"` and omits `"rakapurnama"`
- **AND** the recorded transaction stores `"Renew domain rakapurnama.example"` as `name` and `"rakapurnama.example"` as `merchant`.

#### Scenario: Unrestorable marker in capture model output is stripped safely
- **WHEN** the capture normaliser returns `merchant = "[SELF]"`, new tag `"[SELF]"`, or `item_group = "[self]"` without matching redacted spans
- **THEN** the recorded capture stores no literal `"[SELF]"` in `name`, `merchant`, `tags`, or `item_group`.

### Requirement: Indonesian Transfer Verbs and Credit-Bill Payment Phrasing in Text Capture
Deterministic text-capture parsing SHALL treat `transfer`, `tf`, and `geser` with `ke` as own-account movements when the target resolves to an owned account (excluding `transfer masuk`, which SHALL remain income), and SHALL treat `bayar`/`byr`/`lunasi` targeting an owned active credit account (not introduced as a payment method via `pakai`/`pake`/`via`/`dari`) as a credit-bill movement into that credit account funded by a liquid source.

#### Scenario: Shorthand transfer between own pockets
- **GIVEN** the owner has active pockets `Jago Gopay` and `Jago Tabungan`
- **WHEN** the owner submits `"tf 150rb dari jago gopay ke tabungan"`
- **THEN** the backend SHALL record a Rp 150.000 bilateral movement `Jago Gopay -> Jago Tabungan`
- **AND** neither leg SHALL count as spending or income

#### Scenario: External transfer to another person stays an expense
- **GIVEN** `Budi` is not an owned account
- **WHEN** the owner submits `"transfer 100rb ke Budi dari BCA"`
- **THEN** deterministic parsing SHALL NOT force the capture into an own-account movement
- **AND** `"transfer masuk 500rb ke BCA"` SHALL continue parsing as `income`

#### Scenario: Paying a credit account bill from a liquid wallet
- **GIVEN** the owner has an active credit account `SPayLater` and liquid wallet `ShopeePay` with sufficient balance
- **WHEN** the owner submits `"bayar spaylater 4,4jt dari shopeepay"`
- **THEN** the backend SHALL record a Rp 4.400.000 bilateral movement `ShopeePay -> SPayLater`
- **AND** it SHALL NOT record an ordinary expense

#### Scenario: Paying a credit bill without naming the funding source asks for a liquid account
- **GIVEN** the owner has an active credit account `SPayLater` and no funding source is named in the text
- **WHEN** the owner submits `"bayar tagihan spaylater 500rb"`
- **THEN** the backend SHALL return `needs_detail` asking for the source account from active liquid accounts only
- **AND** credit accounts SHALL NOT be offered as the funding source

### Requirement: Corrections of Typed Entries Teach Their Phrase
When the owner corrects a typed expense or income, the system SHALL store the row's name, shop, category, pillar and offset as the owner's memory of that phrase, wherever the correction was made. The phrase's remembered account SHALL stay. Undoing a review action SHALL restore the memory it replaced. A row that is or becomes a transfer SHALL teach nothing.

#### Scenario: Corrected pillar of a phrase that names a shop
- **GIVEN** "bubur kedai awan 10rb tunai" recorded by the model with pillar want
- **WHEN** the owner changes its pillar to need and types the same text again
- **THEN** the new entry SHALL have pillar need, `classified_by = rule`, and no model call

#### Scenario: Corrected pillar after an account answer
- **GIVEN** "bubur ayam 10rb" recorded with the model's pillar want after the owner answered which account paid
- **WHEN** the owner changes its pillar to need and types "bubur ayam 12rb"
- **THEN** it SHALL be recorded on the same account with pillar need

#### Scenario: Correction made in bulk
- **WHEN** the owner sets the pillar of several typed entries at once
- **THEN** the phrase of each SHALL be remembered with that pillar

#### Scenario: Undone review action
- **GIVEN** a review action that corrected a typed entry
- **WHEN** the owner undoes the action
- **THEN** the phrase's memory SHALL be what it was before

#### Scenario: Another account
- **WHEN** one owner corrects a phrase that another owner also uses
- **THEN** the other owner's memory SHALL NOT change

### Requirement: Pillars Learned by Item
When the model classifies a typed expense, its pillar SHALL come from the latest 10 recorded captures of the same item group and category, an owner's decision counting twice, when (agreeing + 1) / (total + 2) is at least 0.75 and at least one agreeing entry is the owner's decision. Otherwise the model's pillar SHALL be used. An owner's answer and the phrase's own memory SHALL come first.

#### Scenario: Agreeing corrections carry over
- **GIVEN** "bubur ayam" and "bubur ikan" recorded as want and both corrected to need
- **WHEN** the owner types "bubur telur 10rb tunai" and the model answers want in the same category
- **THEN** it SHALL be recorded with pillar need

#### Scenario: One exception does not flip an item
- **GIVEN** six "parkir" entries left at need and one corrected to want
- **WHEN** a new parking phrase is typed and the model answers need
- **THEN** it SHALL be recorded with pillar need

#### Scenario: The model does not confirm itself
- **GIVEN** three "bubur" entries recorded as want and never corrected
- **WHEN** a new "bubur" phrase is typed and the model answers need
- **THEN** it SHALL be recorded with pillar need

#### Scenario: Another category
- **GIVEN** "kopi" entries in "Makanan & Minuman" corrected to need
- **WHEN** the model files a new "kopi" phrase in "Jajan & Nongkrong" with pillar want
- **THEN** it SHALL be recorded with pillar want

#### Scenario: Whole category changed
- **WHEN** only the category's own pillar was changed
- **THEN** its entries SHALL NOT count as the owner's decisions about an item

### Requirement: Past Corrections Teach Phrases Once
An upgrade SHALL store the latest correction already made to each typed phrase as the owner's memory of it, without changing any transaction. It SHALL skip transfers, deleted rows, undone captures and phrases whose category the owner answered later.

#### Scenario: Correction made before the upgrade
- **GIVEN** a typed entry recorded as want and corrected to need before the upgrade
- **WHEN** the upgrade has run and the same phrase is typed
- **THEN** it SHALL be recorded with pillar need

#### Scenario: Upgrade run twice
- **WHEN** the upgrade's statement runs again
- **THEN** no memory and no transaction SHALL change
