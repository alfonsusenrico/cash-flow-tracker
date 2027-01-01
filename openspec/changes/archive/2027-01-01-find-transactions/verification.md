# Verification

Tested on 2027-01-01 on branch `feat/find-transactions`, based on `main` at `a701e796`. The browser checks ran before the rebase, which changed no file of this change. All data is synthetic.

| Check | Result |
| --- | --- |
| Backend tests, PostgreSQL 16 with V1–V64 by Flyway, four parts on separate databases | 2,942 passed |
| `tests/test_ledger_search.py` | passed |
| Web tests | 1,292 passed |
| Type-check, lint, production build | passed |
| `openspec validate --all` | 91 passed |

Since `name-hand-made-moves`, a move without a typed name carries its destination in its name, so searching the destination matches the sending side too. It stays one row, and `test_ledger_search.py` covers it.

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
