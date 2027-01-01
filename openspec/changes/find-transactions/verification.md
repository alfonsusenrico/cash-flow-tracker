# Verification

Tested on 2027-01-01 on the working tree of `feat/find-transactions`, based on `main` at `cf552385`. All data is synthetic.

| Check | Result |
| --- | --- |
| Backend tests, PostgreSQL 16 with V1–V63 by Flyway, four parts on separate databases | 2,928 passed, 4 failed |
| `tests/test_ledger_search.py` | passed |
| Web tests | 1,292 passed |
| Type-check, lint, production build | passed |
| `openspec validate --all` | 91 passed |

The four failures also occur on an unchanged `main` on the first day of a month: one in `test_analysis_calendar_flow.py` and three in `test_monthly_comparison.py`. A fifth test failed once because the parts were first ordered by file size, which left the shared test client signed in. In the normal file order it passes.

## In the browser (Chromium, Indonesian)

| | Before | After |
| --- | --- | --- |
| "Kredit" at 390 px, strip ends at 374 | 692–773, off screen | "Kredit / Paylater" at 248–371 |
| "Kredit" at 1024 px | cut off | visible, types on two lines |
| Chosen credit type at 390 px | off screen | in view |
| Moves listed twice when searching "GoPay" | 5 | 0 |

- 360, 390 and 1440 px: Filter sets `type=credit`, an empty period offers "Lihat semua waktu" and lists the older rows, and no page scrolls sideways. At 360 px the last letters of "Kredit / Paylater" are cut.
- 390 and 1440 px: typing "paylater" or "kredit" in the palette offers the credit transactions and every credit account.
- 1440 px: the palette lists each pocket once, and "Lihat di Transaksi" opens the account's own rows.

## Not verified
Safari, a real phone, a screen reader, and the speed of the search on the production data.
