# Verification

Tested on 2027-01-01 on branch `feat/simpler-menus`, on top of `feat/find-transactions` and `main` at `a701e796`, because both changes edit the same ledger requirement. The browser checks ran before the rebase, and once more with all three steps together. All data is synthetic.

| Check | Result |
| --- | --- |
| Web tests | 1,298 passed, with the tests of `find-transactions` |
| Type-check, lint, production build | passed |
| `openspec validate simplify-menus --strict` | valid |
| `openspec validate --all` after archiving | 90 passed. With `--strict`, one requirement, "Analisis Tabs in the URL", exceed 500 characters: follow-up |
| Backend tests | 2,942 passed on `feat/find-transactions`. This change has no backend file |

## In the browser (Chromium, Indonesian, 390, 1024 and 1440 px)
- The four tabs fit at 390 px without scrolling. Moving from Peta Aliran with the arrow key opens the report and focus stays on "Laporan". Home returns to Ringkasan.
- `/laporan?basis=month&start=2026-11-01` and `/laporan?lengkapi=1&…` still open that report and its classification window.
- "Lainnya" has six rows, and the bell in the phone header opens the notifications.
- "Perlu dipilih" on Beranda leads to the classification of the running period.
- Pengaturan shows 5, 4 and 2 sections under Notifikasi, Keuangan and Akun. Kategori lists the categories, its form takes focus, and "Kembali" gives focus back.
- The "…" menu of Transaksi holds only "Gabungkan dua transaksi".
- No page scrolls sideways.

## Not verified
Safari, a real phone, a screen reader, and the link from the phone app (its address is unchanged).
