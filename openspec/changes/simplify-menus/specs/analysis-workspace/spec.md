## MODIFIED Requirements

### Requirement: Analisis Tabs in the URL
`/insights` and `/laporan` SHALL show the tabs Ringkasan, Kalender, Peta Aliran and Laporan as one ARIA tab list with arrow-key, Home and End navigation, drawn as underline tabs with a 2 px bar under the selected one. Laporan SHALL be selected on `/laporan`. On `/insights` the selected tab SHALL be the query parameter `tab` (`ringkasan`, `kalender`, `aliran`); a missing or unknown value SHALL select Ringkasan. Changing the tab, the day (`day`) or the flow view (`view`) SHALL update the URL without a round trip and keep every other parameter.

#### Scenario: Old link
- **WHEN** the owner opens `/insights`
- **THEN** Ringkasan SHALL be selected and the page SHALL render as before the tab parameter existed

#### Scenario: Tab from a link
- **WHEN** the owner opens `/insights?tab=kalender&day=2026-11-02`
- **THEN** Kalender SHALL be selected with 2 November as the selected day

#### Scenario: Unknown tab
- **WHEN** the owner opens `/insights?tab=grafik`
- **THEN** Ringkasan SHALL be selected and no error SHALL be shown

#### Scenario: Switching from a URL with a query
- **GIVEN** the page was opened at `/insights?tab=aliran`
- **WHEN** the owner selects Ringkasan
- **THEN** the URL SHALL become `/insights?tab=ringkasan` and the Ringkasan panel SHALL render

#### Scenario: Opening the report of a finished period
- **GIVEN** October 2026 is finished and is the period shown on Ringkasan
- **WHEN** the owner selects Laporan
- **THEN** `/laporan?basis=month&start=2026-10-01` SHALL open with focus still on the tab, and returning to Ringkasan SHALL show October again

#### Scenario: Opening the report during a running period
- **WHEN** the running period is shown and the owner selects Laporan
- **THEN** the latest finished report of that basis SHALL open

#### Scenario: A new report
- **WHEN** the latest report is ready and fresh
- **THEN** the Laporan tab SHALL show a muted 1 and announce "laporan baru siap"

#### Scenario: Underline tabs and the report link
- **WHEN** Analisis is shown at 1440 px
- **THEN** the selected tab SHALL carry a 2 px accent bar under it and the others none; at 390 px the four tabs SHALL be at least 44 px high and fit without scrolling

### Requirement: Ringkasan Context Panel
Ringkasan's context panel SHALL show "Tagihan & langganan" with the detected charges' count and monthly-equivalent total, the four largest charges as rows that open their ledger rows, "Lihat semua" opening a centered dialog with every charge and its plan state, and "Jadikan rencana". The monthly report SHALL be reached through its tab only.

#### Scenario: Bills panel
- **GIVEN** eight detected charges with a monthly equivalent of Rp 2.428.990
- **WHEN** Ringkasan is shown at 1440 px
- **THEN** the panel SHALL read "8 · Rp 2.428.990/bln", list four charges, and "Lihat semua" SHALL open a dialog listing all eight with "Sudah ada rencana" or "Jadikan rencana"

#### Scenario: Report link
- **GIVEN** the October 2026 report is ready
- **WHEN** Ringkasan is shown
- **THEN** the panel SHALL hold no link to the report

#### Scenario: One Rincian per page
- **WHEN** Ringkasan is shown
- **THEN** the only control named "Rincian" SHALL be the hero's
