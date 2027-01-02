# habit-learning Specification

## Purpose
Learn the owner's habits from their own answers about merchant-less payments, so that a payment the owner has classified the same way again and again is recorded without a question, a weaker pattern is offered first, and the question rate visibly falls.

## Requirements

### Requirement: Habit Evidence Is the Owner's Own Labels
Habit evidence SHALL come only from the owner's feedback rows: purpose answers that classified the row as reviewed, corrections, and captures the owner classified. Automatic classifications, accepted history suggestions, unclassified text answers, rows recorded from a habit, undone labels, undo rows and other owners' rows SHALL never count. Only the latest remaining feedback row of each transaction SHALL count.

#### Scenario: Automatic and unconfirmed labels
- **GIVEN** three purpose answers whose text the normaliser could not classify, three AI-classified captures and three accepted history suggestions for one habit key
- **WHEN** another payment with that key is recorded
- **THEN** it SHALL be asked and no habit guess SHALL be offered

#### Scenario: Habit records are not evidence
- **GIVEN** a key with three agreeing owner answers whose next payment was recorded from the habit
- **WHEN** a further payment with that key is recorded
- **THEN** its basis SHALL still be "3 dari 3 jawaban sebelumnya" and no feedback row SHALL have been written by the habit record

#### Scenario: Another owner's labels
- **GIVEN** another owner's three agreeing labels with the same account id, signature and amounts
- **WHEN** the owner's payment is recorded
- **THEN** it SHALL be asked and no habit guess SHALL be offered

#### Scenario: Answer later corrected
- **WHEN** a transaction has a purpose answer and a later correction
- **THEN** only the correction SHALL count for that transaction

#### Scenario: Labels written before the migration
- **GIVEN** feedback rows written before V39 without review state
- **WHEN** habit evidence is read
- **THEN** a purpose answer SHALL count only when its event recorded the same reply as reviewed, and a capture SHALL NOT count

#### Scenario: Undone answers
- **GIVEN** three agreeing owner answers for one key, the third of which the owner undid in Tinjau
- **WHEN** another payment with that key is recorded
- **THEN** its basis SHALL be "2 dari 2 jawaban sebelumnya" and it SHALL be asked, because support is below 3

### Requirement: Habit Key and Amount
A habit SHALL be keyed by institution, bank category signature and observed account. Labels within ±25% of the payment, that is when each amount is at most 1.25 times the other, SHALL decide first. When they do not settle it, the key's labels of any amount SHALL decide, unless a label within ±25% contradicts them. Labels of any amount SHALL record a payment only up to twice the largest confirmed amount of the leading classification. Local time and weekday SHALL NOT be part of the key.

#### Scenario: Amount outside the band
- **GIVEN** three agreeing answers for Groceries payments of Rp 11.500 to Rp 12.500 on BCA Harian
- **WHEN** a Rp 16.000 Groceries payment on BCA Harian is recorded
- **THEN** it SHALL be recorded from the habit

#### Scenario: Unusually large amount
- **GIVEN** the same three answers, the largest for Rp 12.500
- **WHEN** payments of Rp 25.000 and Rp 25.001 are recorded
- **THEN** the first SHALL be recorded from the habit, and the second SHALL be asked with the habit's guess first

#### Scenario: Near answer that differs
- **GIVEN** nine agreeing answers around Rp 12.000 and one different answer for Rp 20.000
- **WHEN** a Rp 20.000 payment of the key is recorded
- **THEN** it SHALL be asked, although nine of ten answers agree

#### Scenario: Two purposes at two amounts
- **GIVEN** three answers in one category around Rp 12.000 and three in another around Rp 80.000
- **WHEN** a Rp 80.000 payment of the key is recorded
- **THEN** it SHALL be recorded from the three answers near that amount

#### Scenario: Band edges
- **WHEN** a Rp 50.000 payment is compared with labels of Rp 40.000 and Rp 39.999
- **THEN** the first SHALL be near the payment and the second SHALL NOT

### Requirement: Habit Agreement and Weighting
Over the latest 10 labelled payments considered for the payment, the system SHALL record automatically only when at least 3 payments are labelled and at least 90% of their weight agrees on one category and Kakeibo pillar. An answer SHALL weigh 1 and a correction 2. Time of day and weekday SHALL only break ties.

#### Scenario: Three of three
- **WHEN** three answers agree on "Makanan & Minuman" with pillar need
- **THEN** the next payment of the key SHALL be recorded automatically

#### Scenario: Two answers
- **WHEN** only two answers exist
- **THEN** the next payment SHALL be asked with the habit's guess first

#### Scenario: Three of four
- **WHEN** three answers agree and one answer differs (75%)
- **THEN** the next payment SHALL be asked with the habit's guess first

#### Scenario: Correction outweighs an answer
- **WHEN** nine answers agree and one correction differs
- **THEN** the agreement SHALL be 9 of 11 and the next payment SHALL be asked, whereas nine agreeing answers and one differing answer SHALL be recorded automatically

#### Scenario: Changed habit
- **WHEN** a key has five older labels in one category and ten newer labels in another
- **THEN** only the ten newer labels SHALL count

### Requirement: Correction Re-Asks
An owner edit that changes the classification of a habit-recorded row SHALL write a `correction` feedback row whose previous classifier is `habit`, and the habit SHALL be re-evaluated from the stored feedback for the next payment, without any cached state.

#### Scenario: Correction of a habit record
- **GIVEN** a key with three agreeing answers and a payment recorded from the habit
- **WHEN** the owner changes that payment's category and then another payment of the key is recorded
- **THEN** the other payment SHALL be asked, with a basis of 3 agreeing of 4 labelled payments

### Requirement: Payments a Habit Never Records
A habit SHALL record only an unpaired merchant-less expense that would otherwise get a purpose question, on the account the habit was learned for, in an active non-movement expense category. Income, movements, own-account or transfer-shaped payments, payments naming the owner, ambiguous movement legs and payments whose account still needs confirmation SHALL never be recorded from a habit.

#### Scenario: Income
- **GIVEN** three agreeing owner labels for masked incoming transfers
- **WHEN** another such transfer is recorded
- **THEN** it SHALL NOT be recorded from a habit

#### Scenario: Transfer-shaped payment
- **GIVEN** three agreeing labels for "You spent IDR 50,000.00 at Transfer." payments
- **WHEN** another one is recorded
- **THEN** it SHALL NOT be recorded from a habit

#### Scenario: Movement category labels
- **GIVEN** three labels in "Internal Movement" for one key
- **WHEN** another payment of the key is recorded
- **THEN** no habit guess SHALL be offered and it SHALL NOT be recorded from a habit

### Requirement: Recording From a Habit
A payment recorded from a habit SHALL take the habit's category and pillar, its settled or neutral name, `classified_by = habit`, `review_status = reviewed`, no confidence and no purpose question, SHALL keep the notification's amount, date and account, SHALL NOT call the model, and SHALL store the basis on its event. Re-sending the same notification SHALL change nothing.

#### Scenario: Recorded without a question
- **GIVEN** three agreeing answers "makan siang" in "Makanan & Minuman" for Rp 12.000 Groceries payments on BCA Harian
- **WHEN** another Rp 12.000 Groceries payment is recorded
- **THEN** the row SHALL have that category, pillar need and notes "makan siang", `classified_by = habit` and `review_status = reviewed`, the notification's amount, date and account, and SHALL appear neither in the review queue nor in the attention count

#### Scenario: Model not called
- **GIVEN** the notification AI is enabled and a habit applies
- **WHEN** the event is processed
- **THEN** the provider SHALL NOT be called and the row SHALL be recorded from the habit

#### Scenario: Re-processing
- **WHEN** the same notification payload is sent again
- **THEN** the same event and result SHALL be returned, one transaction SHALL exist and no feedback row SHALL be added

#### Scenario: Paired later as a movement
- **WHEN** a habit-recorded expense is linked to an income as a movement
- **THEN** its classifier SHALL become `system`

### Requirement: Habit Guess First
When a payment with habit labels is asked, its first suggestion SHALL be the habit's guess, kind `habit`, labelled "Sepertinya <kategori>?", carrying the settled name or else the neutral one, the category, the pillar and its basis; an identical history suggestion SHALL NOT be repeated. On Tinjau, the guess's button SHALL show the basis as "<n> dari <m> jawaban sebelumnya", and the basis SHALL be part of the button's accessible name.

#### Scenario: Guess after two answers
- **GIVEN** two answers "makan siang" in "Makanan & Minuman"
- **WHEN** a third payment of the key is asked
- **THEN** its first suggestion SHALL be "Sepertinya Makanan & Minuman?" with notes "makan siang" and basis 2 of 2

#### Scenario: Basis on Tinjau
- **GIVEN** an open question whose habit guess has a basis of 3 agreeing of 4 labelled payments
- **WHEN** the owner opens Tinjau
- **THEN** the guess's button SHALL read "Sepertinya Makanan & Minuman?" with "3 dari 4 jawaban sebelumnya", its accessible name SHALL include both, and the other suggestions SHALL show no basis

### Requirement: Habit Kill Switch
With `HABIT_AUTO_RECORD_ENABLED=false` no payment SHALL be recorded from a habit, and the guess SHALL still be offered first. The default SHALL be true.

#### Scenario: Switched off
- **GIVEN** three agreeing answers and the setting false
- **WHEN** another payment of the key is recorded
- **THEN** it SHALL be asked with "Sepertinya Makanan & Minuman?" first and `classified_by = rule`

### Requirement: Habit Explanation
A habit-recorded row SHALL be explained everywhere it is shown: the companion result (1.8.0 and later) SHALL carry `habit` with the label "Dicatat dari kebiasaan: <kategori>" and the basis "<n> dari <m> jawaban sebelumnya"; the ledger list and detail SHALL carry `habit_basis`; the web ledger row and edit dialog SHALL show "Dicatat dari kebiasaan" with the basis, and the classifier SHALL read "Kebiasaan". After an owner edit the explanation SHALL disappear.

#### Scenario: Companion result
- **WHEN** a 1.8.0 companion reads a habit-recorded result
- **THEN** it SHALL include `habit.label` "Dicatat dari kebiasaan: Makanan & Minuman" and `habit.basis` "3 dari 3 jawaban sebelumnya"

#### Scenario: Ledger
- **WHEN** the owner views a habit-recorded row in the ledger and opens it
- **THEN** the row SHALL show "Dicatat dari kebiasaan · 3 dari 3" and the dialog "Dicatat dari kebiasaan: <kategori>" with "3 dari 3 jawaban sebelumnya"

#### Scenario: Owner classified the row
- **WHEN** the owner changed the row's category
- **THEN** no habit label SHALL be shown

### Requirement: Weekly Question Rate
`GET /api/dashboard/question-rate?weeks=1..26` (default 8) SHALL report, per local week oldest first with the current one in progress, the owner's notification and capture expenses and incomes that are not movement legs or fees: recorded, asked, answered, recorded by memory, habit, AI or other rules, and owner corrections (of which on habit rows). Undone corrections SHALL not count. Only real counts SHALL be reported and an out-of-range `weeks` SHALL be rejected with 422.

#### Scenario: Outcomes counted
- **GIVEN** in one week three answered questions, one open question, two habit records, one rule-recorded merchant payment and one capture recorded from memory
- **WHEN** the rate is requested for that week
- **THEN** it SHALL report 8 recorded, 4 asked, 3 answered, 1 by memory, 2 by habit, 0 by AI and 1 by other rules

#### Scenario: Correction week
- **WHEN** the owner corrects a habit-recorded row
- **THEN** the correction SHALL be counted in the week it was made, also as a habit correction

#### Scenario: Invalid range
- **WHEN** `weeks` is 0 or 27
- **THEN** the response SHALL be 422

#### Scenario: Undone answer and correction
- **GIVEN** in one week an answered question whose answer the owner undid, and a correction the owner undid
- **WHEN** the rate is requested for that week
- **THEN** the question SHALL count as asked but not answered, and no correction SHALL be counted

### Requirement: Seberapa Sering Ditanya Panel
Pengaturan › Kebiasaan SHALL show a "Seberapa sering ditanya" panel listing the weeks newest first with "Ditanya <n> dari <m> (<p>%)", the shares by memory, habit, AI, other rules and answered, and the corrections; a week without recorded payments SHALL say so, no data SHALL give an honest empty state, and a failed load SHALL show no figures. Analisis SHALL NOT show the panel.

#### Scenario: Weekly figures
- **WHEN** the current week has 20 recorded payments, 3 asked and 5 by habit
- **THEN** Pengaturan › Kebiasaan SHALL mark it "berjalan" and show "Ditanya 3 dari 20 (15%)" and "Kebiasaan 5 (25%)"

#### Scenario: No data
- **WHEN** no notification or capture payment was recorded in the eight weeks
- **THEN** the panel SHALL say so and show no figures

#### Scenario: Not on Analisis
- **WHEN** the owner opens any tab of Analisis
- **THEN** no "Seberapa sering ditanya" or "Kebiasaan dihafal" panel SHALL be shown, and Pengaturan › Kebiasaan SHALL show the weekly panel after the habit and top-up tables

### Requirement: Habit List API
`GET /api/habits` SHALL return, for the authenticated owner only and without changing any state, the learned habits, the learned top-up patterns, the auto-record switch states (`auto_record.habits`, `auto_record.topups`) and the thresholds in use, at most 100 entries per list, newest first, with `truncated` when more exist. It SHALL never return a notification text signature, SHALL use a constant number of statements, and SHALL log no merchant name, amount or label.

#### Scenario: Owner scoping
- **WHEN** another owner calls `GET /api/habits`
- **THEN** none of the first owner's entries SHALL be returned

#### Scenario: Not signed in
- **WHEN** the endpoint is called without a session or API key
- **THEN** it SHALL answer 401

#### Scenario: Read only
- **WHEN** the endpoint is called
- **THEN** no row in any table SHALL change and no model provider SHALL be called

### Requirement: Habit List Entries
A habit entry SHALL describe one habit key (account, institution and text signature) from the owner's live labels, with the evidence, filters, window and weights of the habit decision. An entry SHALL carry `key`, `label`, `name` (the settled name or null), `account`, `category`, `kakeibo`, `amount_anchor`, `amount_limit`, `confirmations`, `agreeing`, `agreement`, `state` and `last_confirmed_at`.

#### Scenario: Entry fields and states
- **WHEN** the owner calls `GET /api/habits`
- **THEN** each habit's `label` SHALL be the owner-labelled merchant name or "Tanpa nama toko" with the institution's name, and its `state` SHALL be `learning` below three labels, `ready` at the habit threshold, and `conflicting` at three or more labels below the agreement threshold

#### Scenario: A ready habit
- **GIVEN** three live owner labels "Makanan & Minuman" for Rp 30.000, 31.000 and 28.000 at "Kedai Awan" from Dompet Digital
- **WHEN** the owner calls `GET /api/habits`
- **THEN** one entry SHALL have `label` "Kedai Awan", `category.name` "Makanan & Minuman", `confirmations` 3, `agreeing` 3 and `state` "ready"

#### Scenario: Still learning and conflicting
- **WHEN** one key has two labels and another has three labels of which one disagrees
- **THEN** the first SHALL be `learning` and the second `conflicting`

#### Scenario: Undone labels do not count
- **GIVEN** a key with three labels, one of which was undone in Tinjau
- **WHEN** the owner calls `GET /api/habits`
- **THEN** the entry SHALL report `confirmations` 2 and `state` "learning"

#### Scenario: Two amount bands of one merchant
- **WHEN** a key has three labels near Rp 30.000 in one category and two near Rp 250.000 in another
- **THEN** the list SHALL hold two entries, anchored near Rp 30.000 (`ready`) and near Rp 250.000 (`learning`), both with a null `amount_limit`

### Requirement: Learned Top-up Entries
A top-up entry SHALL describe one learned pattern (source account and exact amount) from the owner's top-up answers, with `source_account`, `amount`, the leading `product` (`id`, `name`, `parent_name`), `confirmations`, `state` (the same three values with the top-up thresholds) and `last_confirmed_at`.

#### Scenario: A learned top-up
- **GIVEN** two accepted conversions of Rp 112.590 from "RDN Contoh" into "Bibit Contoh · Reksa Dana A"
- **WHEN** the owner calls `GET /api/habits`
- **THEN** `topups` SHALL hold one entry with that source, amount and product, `confirmations` 2 and `state` "learning"

### Requirement: Kebiasaan Settings Section
Pengaturan SHALL have a Kebiasaan section at `/settings/kebiasaan` that shows `GET /api/habits`: the auto-record states of habits and of top-ups as read-only status rows set by the server, a list of payment habits and a list of learned top-ups, each row with what was found, what it is recorded as, how often it was confirmed, its settled name, the amount limit of a ready habit, and its status. It SHALL offer no edit, forget or switch control, and amounts SHALL respect "Sembunyikan saldo".

#### Scenario: Viewing learned habits
- **WHEN** the owner opens Kebiasaan with one ready habit and one learning top-up
- **THEN** the habit row SHALL read "Kedai Awan · Dompet Digital", "Makanan & Minuman · Keinginan · 3× dikonfirmasi" and "Dicatat otomatis", and the top-up row SHALL read "Rp 112.590 dari RDN Contoh", "Bibit Contoh · Reksa Dana A · 2× dikonfirmasi" and "Masih belajar · 2 dari 3"

#### Scenario: Server states are not switches
- **WHEN** the owner reaches "Pencatatan otomatis dari kebiasaan" by keyboard
- **THEN** it SHALL read "Aktif" or "Nonaktif" as text, and no switch, checkbox or button SHALL be offered for it

#### Scenario: Name and amount limit
- **GIVEN** a ready habit with the settled name "makan siang" and an amount limit of Rp 60.000
- **WHEN** the owner opens Kebiasaan
- **THEN** its row SHALL include "disimpan sebagai "makan siang"" and "sampai Rp 60.000", and the amount SHALL be hidden with "Sembunyikan saldo"

### Requirement: Kebiasaan Status and Empty States
Each Kebiasaan row SHALL state its status in words: "Dicatat otomatis", "Masih belajar · <n> dari 3", "Jawaban berbeda, tetap ditanya", or "Siap, pencatatan otomatis nonaktif" when the server switch is off. An empty list SHALL say plainly that nothing has been learned yet and how learning happens. A failed load SHALL show an error with a retry, never an empty table.

#### Scenario: Load fails
- **WHEN** `GET /api/habits` fails
- **THEN** the section SHALL show an error with "Coba lagi" and no table

#### Scenario: Nothing learned yet
- **WHEN** the owner has no habit and no top-up pattern
- **THEN** the section SHALL say "Belum ada kebiasaan yang dipelajari." with one sentence on how answers in Tinjau teach the app

#### Scenario: Server switch off
- **WHEN** `HABIT_AUTO_RECORD_ENABLED` is false and a habit is ready
- **THEN** its status SHALL read "Siap, pencatatan otomatis nonaktif" and the auto-record fact SHALL say it is off

### Requirement: Capture Undo Reverts Its Label
Undoing a typed capture SHALL append an `undo` feedback row whose `reverts_feedback_id` names the capture's `capture` feedback row, in the same database transaction as the rest of the undo, and SHALL NOT update or delete the capture row. Habit evidence, purpose suggestions, the question rate and the habit list SHALL then ignore the capture's label through the shared live-label condition. A capture without a feedback row SHALL undo as before.

#### Scenario: Undone capture is not habit evidence
- **GIVEN** an owner-classified capture
- **WHEN** the owner undoes the capture
- **THEN** `classification_feedback` SHALL gain one `undo` row naming the capture row, the capture row SHALL be unchanged, and the capture's label SHALL no longer be a live label for any reader

#### Scenario: Undo fails midway
- **WHEN** the undo's database transaction fails after the `undo` row was written
- **THEN** the `undo` row SHALL be rolled back with the rest, and the capture SHALL stay recorded

#### Scenario: Replay of a capture undo
- **WHEN** the same capture undo is sent twice
- **THEN** only one `undo` row SHALL exist for the capture row

### Requirement: Settled or Neutral Name
A habit's name and merchant SHALL be reused only when at least 90% of the agreeing labels' weight has the same one. Otherwise the row SHALL get no merchant and a neutral name that states only what the notification says, such as "QRIS BCA" or "Pengeluaran Groceries".

#### Scenario: Names that differ
- **GIVEN** three answers in one category named "makan siang", "kopi" and "nasi goreng"
- **WHEN** another payment of the key is recorded from the habit
- **THEN** its name SHALL be "Pengeluaran Groceries", and none of the three names

#### Scenario: QRIS payment without a settled name
- **GIVEN** three agreeing answers with different names for QRIS payments from BCA that name no shop
- **WHEN** another such payment is recorded from the habit
- **THEN** its name SHALL be "QRIS BCA"

### Requirement: Habit Entry Amounts
A key whose labels agree SHALL be one entry with `amount_limit`, the largest amount it records. Otherwise each amount band SHALL be an entry with a null `amount_limit`, anchored at its newest label's amount.

#### Scenario: One purpose at two amounts
- **WHEN** a key has three labels near Rp 30.000 and two near Rp 250.000, all in one category
- **THEN** the list SHALL hold one `ready` entry with `confirmations` 5 and an `amount_limit` of twice the largest label

### Requirement: Learned Arrival Entries
`GET /api/habits` SHALL list each learned arrival source under `arrivals` with the receiving account, the bank's wording, the leading source account, agreeing and total choices, `state` (the same values as other entries) and the last choice's time. Kebiasaan SHALL show them as "Uang masuk".

#### Scenario: A learned deposit
- **GIVEN** two cash deposits on "Bank Contoh" completed from "Dompet Contoh"
- **WHEN** the owner opens Kebiasaan
- **THEN** one entry SHALL name both accounts, "2 dari 2", and that it is recorded automatically

#### Scenario: Nothing learned
- **WHEN** no arrival has an earlier choice
- **THEN** `arrivals` SHALL be empty and Kebiasaan SHALL leave the group out
