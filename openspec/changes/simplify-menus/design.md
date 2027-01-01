# Design

1. **`/laporan` keeps its address and shares a frame with `/insights`.** A route group gives both pages one layout with the tabs, so focus stays on the tab while the page below changes. Rejected: `/insights?tab=laporan` with a redirect, because the report's own `basis` and `start`, the server's links and the phone app's link would all need rewriting.
2. **The report tab follows the period only when that period is finished.** A finished period opens its own report. For the running one it opens the latest finished report, as the menu entry did. The period chosen on the other tabs is kept when returning.
3. **Settings are grouped by what the owner wants to change.** Everything about reading bank notifications is together: devices, mapping, sender names, habits and the test session. Addresses stay.
4. **One category manager, two places.** The dialog on Analisis and the page in Pengaturan share the same list, form and requests. Rejected: a settings page with only a button to the dialog, which costs one more tap.
5. **"Perlu dipilih" opens the classification window of the period.** It lists every entry without a pillar, including checked ones, which Tinjau leaves out.
6. **"Lainnya" keeps the palette**, because the phone header's search goes to Transaksi only.
7. **"Siklus gaji" comes before "Bulan kalender" on every tab.** The report had the opposite order, so the two buttons swapped places when changing tabs.

## Risks
The sidebar loses a familiar entry. The palette still finds "Laporan", and the count on Analisis leads to it.

## Rollback
Revert the merge. Nothing is stored differently.
