## RENAMED Requirements

- FROM: `### Requirement: Habit Key and Amount Band`
- TO: `### Requirement: Habit Key and Amount`

## MODIFIED Requirements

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

## ADDED Requirements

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
