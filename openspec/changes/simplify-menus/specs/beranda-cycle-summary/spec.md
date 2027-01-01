## MODIFIED Requirements

### Requirement: Beranda Context Panel
Beside the reading column from 1200 px, and after it below, Beranda SHALL show one panel with three blocks. Kekayaan bersih SHALL show the figure and "aset … · utang …" and link to Rekening & Kantong. Ketahanan Dana SHALL be one line of months of essential cost, the emergency balance and the target in months, and link to Target & Tagihan. Kakeibo for the period SHALL list the five spending buckets with amounts and ledger links, with no total and no Tabungan row.

#### Scenario: Net worth once
- **WHEN** a pocket and its parent bank both hold money and a credit account owes Rp 893.000
- **THEN** Kekayaan bersih SHALL count each balance once, equal the figure on Rekening & Kantong, and include Rp 893.000 in its utang

#### Scenario: Unknown essential cost
- **WHEN** the essential monthly cost is unknown
- **THEN** Ketahanan Dana SHALL say that it cannot be computed yet and why, and SHALL NOT show a number of months or a sentinel

#### Scenario: Unclassified spending
- **WHEN** "Belum diklasifikasi" holds Rp 40.000
- **THEN** the Kakeibo block SHALL list it with its amount, its label SHALL link to the ledger with `kakeibo=unclassified` for the period, and "Perlu dipilih" SHALL open the classification of that period, the same window as on Analisis, listing checked entries too

#### Scenario: Panel position
- **WHEN** Beranda is shown at 1440 px and at 1100 px
- **THEN** at 1440 px the panel SHALL be 352 px wide at the right of the reading column, and at 1100 px it SHALL follow the reading column at its full width with every figure inside its block
