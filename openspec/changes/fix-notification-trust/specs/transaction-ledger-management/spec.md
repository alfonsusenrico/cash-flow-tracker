## MODIFIED Requirements

### Requirement: Ledger Type and Waiting Filters
`GET /api/transactions` SHALL accept `type=movement` (internal movements and excluded categories outside top-ups), `type=investment` (top-up legs and Investasi rows), `type=saving` (rows that change "Ditabung & investasi", plus the `investment` rows), `type=credit` (rows on a credit account and cash legs of movements with one) and `waiting=true` (the ledger rows in Tinjau's attention set). With `type=saving` and no other row filter, the summary SHALL carry `saving_net`. `type=transfer` SHALL keep its meaning.

#### Scenario: Waiting filter matches the badge
- **WHEN** the ledger is requested with `waiting=true` and no other filter
- **THEN** `total` SHALL equal the badge's `attention` count without its `held` notifications, which have no ledger row

#### Scenario: Investment tab
- **WHEN** the API is asked for `type=investment` after an RDN Contoh debit was converted into a top-up of Bibit Contoh · Reksa Dana A
- **THEN** both legs of that top-up SHALL be listed and `type=movement` SHALL not list them

#### Scenario: Top-ups under Tabungan & investasi
- **WHEN** the owner selects "Tabungan & investasi" after that conversion, and after a top-up funded from Jago · Tabungan
- **THEN** both top-ups SHALL be listed, the second reading "Pindah saldo", and `saving_net` SHALL be the same as without them

#### Scenario: Savings filter equals Beranda
- **GIVEN** a cycle with Rp 1.000.000 moved from harian into a tabungan pocket, Rp 300.000 taken back out, Rp 50.000 spent from the tabungan pocket and Rp 200.000 of saving-pillar expenses
- **WHEN** the ledger is requested with `type=saving&period=cycle`
- **THEN** it SHALL list those four rows, and `saving_net` SHALL be Rp 850.000, equal to the cycle summary's `tabungan.total`

#### Scenario: Savings net only without other filters
- **WHEN** the ledger is requested with `type=saving&account_id=<id>`
- **THEN** the rows SHALL be filtered, `saving_net` SHALL be `null`, and every existing summary field SHALL keep its value

#### Scenario: Credit type filter
- **GIVEN** a SPayLater purchase of Rp 120.000, a SPayLater fee, a refund on SPayLater, a payment of Rp 470.000 from Jago into SPayLater and an ordinary BCA expense
- **WHEN** the ledger is requested with `type=credit&logical_movements=true`
- **THEN** it SHALL list the purchase, the fee, the refund and one row for the payment, SHALL NOT list the BCA expense, and every existing summary field SHALL be computed over those rows as for any type

#### Scenario: Unknown type
- **WHEN** `type=savings` or another unknown value is sent
- **THEN** the response SHALL be 422, as for any value outside the pattern
