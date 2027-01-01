# Simplify menus

Approved by the owner on 2027-01-01 as step 3 of the web improvement plan, including moving Laporan into Analisis. Accepted by the owner on 2027-01-01.

## Why
The owner finds some navigation redundant or hard to find. The audit confirmed it: the monthly report has a menu entry and two links on Analisis, the phone's "Lainnya" has nine rows of which two repeat the header and Pengaturan, seven of ten settings sit under "Akun", categories are reachable only from the middle of Analisis, and "Perlu dipilih" opens Tinjau from Beranda but the report from Analisis. Tinjau does not even list checked entries without a pillar.

## Expected Outcome
One entry, Analisis, holds the overview, calendar, flow and report. "Lainnya" has six rows. Settings are found under Notifikasi, Keuangan or Akun, with Kategori among them. "Perlu dipilih" opens the same window everywhere.

## What Changes
- Laporan becomes the fourth tab of Analisis. Its address and every old link stay, including the phone app's. The "new report" count moves to Analisis and the tab.
- "Lainnya" lists Analisis, Rekening & Kantong, Target & Tagihan, Split bill, Pengaturan and Palet perintah. Notifications stay on the bell and the theme in Pengaturan.
- Pengaturan is grouped into Notifikasi, Keuangan and Akun, and gains Kategori with the same manager as on Analisis.
- "Pilih" and "Filter" leave the "…" menu of Transaksi because both are buttons on the page. The two report links on Analisis go.
- "Perlu dipilih" on Beranda opens the classification of the period, as on Analisis.
- "Perintah cepat" and "Palet perintah" become one name.

## Non-goals
New figures, changes to the report's content, to the bottom tab bar, or to the phone app. No production access.

## Capabilities
Modified: `executive-sidebar-layout`, `tactile-pulse-ui`, `analysis-workspace`, `currency-conversion-and-settings`, `beranda-cycle-summary`, `transaction-ledger-management`. No project capability is added.

## Impact
Web only. No API, data or migration. `app/insights` and `app/laporan` move into one route group, which does not change their addresses.
