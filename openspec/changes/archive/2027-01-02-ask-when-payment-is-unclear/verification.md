# Verification

Tested on 2027-01-02 on branch `fix/ask-when-unclear`, and again as the base of the three later branches. All data is synthetic. No AI call was made.

| Check | Result |
| --- | --- |
| Backend tests of the affected files on this branch | passed |
| Backend tests, whole suite, on `feat/learn-arrival-sources`, which contains this change | 3,000 passed, 0 failed |
| Web tests, whole suite, on this branch | 1,357 passed, 0 failed |
| Type-check, lint and production build, on `feat/paylater-from-set-aside`, which contains this change | passed |
| `openspec validate --all` | passed |

## In the browser (Chromium, production build of `feat/paylater-from-set-aside`)
Checked in Indonesian and English at 390 and 1280 px, in light and dark.

- A bank notice without a shop is listed as "Pengeluaran Groceries category", without a borrowed shop name, and asks "Apa ini?".
- A shop seen for the first time asks "Kedai Awan, termasuk apa?". The answer keeps the shop's name.
- With the AI switched off, a typed answer is kept as the name, and the payment still waits for its category.
- No page scrolls sideways, and axe finds no serious problem.

## Noted, not changed
Tinjau offers "Kategorinya sudah benar" on a shop's row that has no category yet. `main` does the same.

## Not verified
Safari, a real phone, a screen reader, and answers read by the real model.
