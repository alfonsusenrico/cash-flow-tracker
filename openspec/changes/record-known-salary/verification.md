# Verification

Tested on 2027-01-02 on branch `feat/record-known-salary`, on top of `feat/learn-arrival-sources`. All data is synthetic. No AI call was made.

| Check | Result |
| --- | --- |
| Backend tests, whole suite, on this branch | 3,034 passed, 1 failed. The failing import rule was fixed, and the affected files then passed |
| Backend tests, whole suite, on `feat/paylater-from-set-aside`, which contains this change | 3,110 passed, 0 failed |
| Web tests, whole suite, on this branch | 1,367 passed, 0 failed |
| Type-check, lint and production build, on `feat/paylater-from-set-aside` | passed |
| `openspec validate --all` | passed |

## In the browser (Chromium, production build of `feat/paylater-from-set-aside`)
Checked in Indonesian and English at 390 and 1280 px, in light and dark.

- After two confirmed salaries of Rp6.000.000, one of Rp6.050.000 was recorded as "Gaji" without a question. Its window says "Sama seperti 2 gaji sebelumnya".
- Rp1.500.000 with the same bank wording asks "Apa ini? … jumlahnya beda dari gaji biasanya" and is not recorded as salary.
- No page scrolls sideways, and axe finds no serious problem.

## With the released phone version
The questions keep the form companions 1.8.0 and 2.4.10 accept, checked with payload tests. Nothing was run on a device.

## Not verified
Safari, a real phone and a screen reader.
