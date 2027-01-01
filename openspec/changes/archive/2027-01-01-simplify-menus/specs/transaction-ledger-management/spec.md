## MODIFIED Requirements

### Requirement: Searchable & Filterable Ledger View
The application SHALL provide a `/ledger` screen in the interface language that lists recorded cash movements grouped by local day, newest first. From 1200 px a sticky type and period rail sits beside the list; from 768 to 1199 px a type control sits above it. A search field, "Filter" and the active filters as removable chips sit above the rows, and the period figures match the active filters across all matching rows.

#### Scenario: Required behavior and constraints
- **WHEN** an owner opens or filters the ledger
- **THEN** the following required behavior and constraints hold:

  The application SHALL provide a dedicated `/ledger` screen with real-time filtering:
  1. Full-text search by name, note, merchant, category, goal, debt, and the name of the account or its parent, in a field labelled "Cari nama, rekening, merchant, kategori". A matching internal movement SHALL be one row.
  2. The types "Semua", "Pengeluaran", "Masuk", "Kredit / Paylater", "Pindah saldo" and "Tabungan & investasi", each with the count of rows matching the other filters: in the rail's JENIS group from 1200 px, and in one horizontal type control below 1200 px.
  3. "Filter" opens the "Filter transaksi" dialog and shows the number of active filters. Every active filter, including the search text, is shown as a removable chip below the toolbar only while set. The page's "…" holds only "Gabungkan dua transaksi", because "Pilih" and "Filter" are on the toolbar.
  4. Cash flow figures for the filtered rows: the payday cycle (or labelled calendar month) and cumulative totals, or the selected period's figures, shown as the hero the chosen type calls for ("Transaksi Hero Figures"), matching active filters and independent of how many rows are loaded.
  5. Rows grouped by local day with one sticky heading per day, holding that day's Masuk, Pengeluaran (`spending`), Pindah saldo and the number of rows that are "menunggu jawaban".
  6. Below 768 px, the phone composition of "Mobile Date-Grouped Transaction Ledger"; from 768 px up, the desktop rows at every width.

#### Scenario: Searching transactions by note
- **WHEN** the user types "coffee" in the ledger search input
- **THEN** the list immediately filters to show only transactions containing "coffee" in notes or category name
- **AND** a chip "“coffee”" SHALL appear, and removing it SHALL clear the search

#### Scenario: Filtering transactions by account
- **WHEN** the user selects "Main Bank" in the Filter dialog's Rekening field and applies it
- **THEN** only transactions originating from or transferring into "Main Bank" are displayed, and a chip "Main Bank" SHALL appear

#### Scenario: Displaying running cycle and cumulative cash flow
- **WHEN** the user views the ledger with any number of rows loaded
- **THEN** the figures display the running salary-cycle (or labelled calendar-month) inbound, spending and net cash flow, or the cumulative overall totals without a period, rather than merely summing the loaded rows

#### Scenario: Filtering ledger updates both cycle and cumulative summaries
- **WHEN** the user applies an account, category, or search filter
- **THEN** the ledger figures display the cycle totals and cumulative totals matching the filtered criteria across all matching transactions

#### Scenario: Day heading covers the whole day
- **GIVEN** 60 matching rows, of which 2 November holds rows 45 to 52
- **WHEN** the first 50 rows are loaded
- **THEN** the 2 November heading SHALL show the totals of all 8 rows of that day and SHALL say "2 lagi di hari ini · Muat lagi" under its loaded rows

#### Scenario: Waiting row is counted in its day
- **GIVEN** an expense of Rp 45.000 with an open "Apa ini?" question on 2 November
- **WHEN** the ledger shows 2 November
- **THEN** the day's Pengeluaran SHALL include Rp 45.000 and the heading SHALL say "1 menunggu jawaban", never that it is not counted

#### Scenario: Empty result
- **WHEN** no row matches the filters or the search
- **THEN** the ledger SHALL say "Tidak ada transaksi yang cocok" with "Ubah pencarian atau filter.", the search text SHALL stay visible as a chip, and "Hapus semua filter" SHALL clear every filter except the period

#### Scenario: Empty result within a period
- **GIVEN** the chosen cycle has no credit transaction and an earlier one has
- **WHEN** the owner chooses "Kredit / Paylater"
- **THEN** the ledger SHALL say "Tidak ada yang cocok di periode ini." and "Lihat semua waktu" SHALL list the earlier transactions with the type kept

#### Scenario: Searching an account name
- **GIVEN** two purchases on "SPayLater" that do not mention it in their text, and a payment from "Jago" into it
- **WHEN** the owner searches "spaylater"
- **THEN** the two purchases and one row for the payment SHALL be listed, and no other owner's rows

#### Scenario: Laptop width keeps the desktop rows
- **WHEN** the owner opens Transaksi at 1024 px or 1100 px
- **THEN** the rows SHALL be the one-line desktop rows with time, title, category, pillar and amount, the type control SHALL sit above the search, and the phone layout SHALL NOT appear

#### Scenario: Rail from 1200 px
- **WHEN** the owner opens Transaksi at 1440 px
- **THEN** the JENIS and PERIODE rail SHALL be 200 px wide beside the list with a 32 px gap, stay in view below the top bar while the list scrolls, and no horizontal scroll SHALL appear
