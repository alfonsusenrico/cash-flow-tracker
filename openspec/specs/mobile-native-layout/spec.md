# mobile-native-layout Specification

## Purpose
Define dedicated mobile home, quick-capture and ledger compositions for everyday finance tracking.

## Requirements

### Requirement: Dedicated Mobile Home Information Architecture
Below 768 px Beranda SHALL be one column in the phone order: the hero with Pengeluaran and Ditabung & investasi, "Perlu tindakan", "Aktivitas terbaru" with two-line rows, and the context panel. It SHALL use phone-sized targets.

#### Scenario: Required behavior and constraints
- **WHEN** the application renders Beranda below 768 pixels
- **THEN** it SHALL start with the shell's phone header (brand, search, "Sembunyikan saldo" and the bell) and then the title block with the date and the period line; theme, the account's actions and the companion status SHALL NOT be in the header
- **AND** the first block SHALL be "Aman dipakai sampai gajian" with its line, the split bar, Pengeluaran and Ditabung & investasi, and its "Rincian" opening as a bottom sheet
- **AND** "Perlu tindakan" SHALL follow, then "Aktivitas terbaru", then Kekayaan bersih, Ketahanan Dana and Kakeibo
- **AND** Kakeibo SHALL make all four spending pillars and "Belum diklasifikasi" identifiable
- **AND** secondary analytical charts SHALL remain on Analisis, and the phone tab bar SHALL never cover the last block

#### Scenario: Viewing home dashboard on mobile phone
- **WHEN** a user opens Beranda at 390 px or 320 px
- **THEN** the interface shows the hero, "Perlu tindakan", the activity and the panel in one column without the sidebar, without horizontal scrolling, with every row and button at least 44 by 44 CSS pixels and every inline link at least 24 by 24

#### Scenario: Phone figures match desktop
- **WHEN** the same owner opens Beranda at 390 px and at 1440 px at the same moment
- **THEN** Pengeluaran, Ditabung & investasi, masuk, the waiting amount and the safe amount SHALL be identical in both layouts, with masuk, Terjadwal and the waiting amount read in the Rincian at 390 px

### Requirement: Mobile Bottom-Sheet Quick Capture
The application SHALL render the capture dialog, both its sentence and manual views, as a touch-first bottom sheet below 768 px.

#### Scenario: Required behavior and constraints
- **WHEN** an owner opens capture on a mobile screen
- **THEN** the following required behavior and constraints hold:

  The application SHALL render the capture dialog as a touch-first bottom sheet on mobile screens:
  1. The sheet SHALL have rounded top corners, a visible handle, contained scrolling, accessible dialog semantics, and safe focus behavior.
  2. Amount entry SHALL use high-visibility tabular figures and a numeric input mode without preventing hardware-keyboard entry.
  3. Category selection SHALL use the same select grouped by pillar as desktop, filtered by transaction type.
  4. Kakeibo choices SHALL be one-tap segment options whose selected state is exposed programmatically and whose default follows the selected category.
  5. Account, date, notes, goal or obligation context, receipt attachment, credit terms, errors, and submission results SHALL be functionally equivalent to desktop.
  6. On opening, focus SHALL go to the sheet's title so the soft keyboard does not cover the context.
  7. The sheet SHALL expose `Perpindahan` with eligible source and destination accounts, stacked below 480 px, amount, seconds-precise timestamp, notes, and movement validation through the same atomic movement contract as desktop.

#### Scenario: Opening quick capture on mobile
- **WHEN** a user opens Catat on a 390px viewport
- **THEN** the sentence view and, through "Isi manual", the complete manual fields are available in one touch-first bottom sheet without losing keyboard or assistive-technology operation

#### Scenario: Selecting a category on mobile
- **WHEN** a user selects a category classified as `want`
- **THEN** the Kakeibo segment announces "Keinginan" as selected

#### Scenario: Recording a movement on mobile
- **WHEN** a user selects `Perpindahan` and submits a valid movement in the mobile bottom sheet
- **THEN** the same atomic movement contract is used, with no transaction-only values included

### Requirement: Mobile Date-Grouped Transaction Ledger
Below 768 px the `/ledger` screen SHALL show, in order: the hero "Pengeluaran", "Masuk" and "Bersih" side by side, a horizontally scrolling type control without visible counts that shows "Kredit / Paylater" without scrolling at 390 px and keeps the chosen type in view, the search field with "Filter", and two-line rows in sticky day groups. A row SHALL open the transaction dialog as a bottom sheet. From 768 px up the phone layout SHALL NOT be shown.

#### Scenario: Required behavior and constraints
- **WHEN** an owner views or interacts with the ledger on a mobile screen
- **THEN** the following required behavior and constraints hold:

  The `/ledger` screen SHALL display transactions in chronological date groups on mobile viewports:
  1. Transactions SHALL be grouped under sticky day headings below the 56 px phone header, labelled with the weekday and date and "hari ini" or "kemarin" when they apply.
  2. Each row SHALL be at least 64 px tall with two lines, the title and "{time} · {pillar, category or status}", and the signed amount at the right; tapping it SHALL open a bottom sheet with full details, category, accounts, provenance and the "Hapus" and "Ubah" actions.
  3. Filtering SHALL be reachable through the type control (`Semua`, `Pengeluaran`, `Masuk`, `Pindah saldo`, `Investasi`, `Tabungan & investasi`, each with its count) and the "Filter transaksi" sheet for accounts, categories, pillars, status, source and the period mode.
  4. Every target SHALL be at least 44 by 44 CSS pixels, and the page SHALL NOT scroll horizontally at 390 px or 320 px.

#### Scenario: Inspecting transaction detail on mobile
- **WHEN** a user taps a transaction item in the mobile ledger
- **THEN** a bottom sheet displays the transaction details, linked accounts, receipt state and action buttons without navigating away from the list

#### Scenario: Phone order
- **WHEN** the owner opens Transaksi at 390 px
- **THEN** the hero SHALL come first, then "Masuk" and "Bersih", then the type control, then the search field with "Filter", then the day groups, and no rail SHALL be shown

#### Scenario: Back closes the sheet
- **WHEN** the owner opens a row at 390 px and presses the browser's back
- **THEN** the sheet SHALL close, the list SHALL keep its filters and scroll position, and focus SHALL return to the row

#### Scenario: Merge on a phone
- **WHEN** the owner holds an eligible row for one second at 390 px
- **THEN** selection mode SHALL start with that row checked, and the selection bar SHALL stay visible below the phone header

### Requirement: Phone Rekening & Kantong Composition
Below 768 px, Rekening & Kantong SHALL show the hero, its legend and the two controls first, then Uang harian as a sideways-scrolling wallet of 280 px tiles, then every other group with one tile per row. Every tile SHALL open its detail in a bottom sheet, "Perbarui harga" SHALL sit in the "…" menu, and reordering SHALL use "Atur urutan" with move buttons.

#### Scenario: Rekening on a phone
- **WHEN** the owner opens `/accounts` at 390 px
- **THEN** the hero SHALL come first, the Uang harian tiles SHALL scroll sideways inside their own row, no page SHALL overflow horizontally, and tapping a tile SHALL open its bottom sheet with its actions without scrolling the page

#### Scenario: Closing a sheet returns focus
- **WHEN** a keyboard or switch user closes a tile's bottom sheet with its close control or Escape
- **THEN** focus SHALL return to the tile that opened it

#### Scenario: Smallest width
- **WHEN** the page is shown at 320 px
- **THEN** the hero figure SHALL be 32 px, the controls SHALL scroll inside their boxes, and nothing SHALL overflow the page

### Requirement: Phone Target & Tagihan Composition
Below 768 px Target & Tagihan SHALL show the hero Ketahanan Dana with two supporting figures, then "Tagihan 30 hari ke depan", "Target tabungan" and "Utang & kredit" in one column. Each goal, debt, credit row and plan SHALL open a bottom sheet, and no row SHALL truncate its amounts.

#### Scenario: Target & Tagihan on a phone
- **WHEN** the owner opens `/goals` at 390 px
- **THEN** Ketahanan Dana SHALL come first and each goal row SHALL show its progress text without truncating the amounts

#### Scenario: Phone order
- **WHEN** the owner opens `/goals` at 390 px and at 320 px
- **THEN** the order SHALL be the hero with Dana darurat and Target, Tagihan, Target tabungan, then Utang & kredit, in visual, reading and focus order, with no horizontal overflow and every row at least 44 px tall

### Requirement: Phone Page Actions and Targets
On phones, the page actions of the money pages SHALL sit in the title block: "Tambah rekening" and "Tambah target" visible, "Perbarui harga" and "Tambah utang" in its "…" menu. Every target SHALL be at least 44 by 44 CSS pixels, and a focused control SHALL not be hidden by the sticky phone header or the tab bar.

#### Scenario: Adding a target on a phone
- **WHEN** the owner opens `/goals` at 390 px and tabs to "Tambah target" in the title block
- **THEN** the control SHALL be fully visible below the phone header and above the tab bar with a visible focus outline, and activating it SHALL open the goal form as a bottom sheet

#### Scenario: Adding a debt on a phone
- **WHEN** the owner opens the "…" menu of `/goals` at 390 px and chooses "Tambah utang"
- **THEN** the menu SHALL open as a bottom sheet, and choosing the item SHALL open the debt form as a bottom sheet with focus inside it
