# Verification

Tested on 2027-01-02 on branch `feat/learn-arrival-sources`, on top of `fix/ask-when-unclear`. All data is synthetic. No AI call was made.

| Check | Result |
| --- | --- |
| Backend tests, whole suite, on this branch | 3,000 passed, 0 failed |
| Web tests, whole suite, on `feat/record-known-salary`, which contains this change | 1,367 passed, 0 failed |
| Type-check, lint and production build, on `feat/paylater-from-set-aside`, which contains this change | passed |
| `openspec validate --all` | passed |

## In the browser (Chromium, production build of `feat/paylater-from-set-aside`)
Checked in Indonesian and English at 390 and 1280 px, in light and dark.

- After two cash deposits completed from the same wallet, the next one completed by itself. Its window says "Asal uang: Dari kebiasaan · 2 dari 2 pilihan sebelumnya".
- After the owner changed one automatic deposit to GoPay, the next deposit asked "Dari mana uang ini?" with GoPay first, because a correction weighs 2. One tap completed the move.
- Kebiasaan lists the deposit under "Uang masuk" with "Jawaban berbeda, tetap ditanya".
- No page scrolls sideways, and axe finds no serious problem.

## With the released phone version
The question is sent in the form companions 1.8.0 and 2.4.10 already accept. This was checked with payload tests and by reading a local server's reply over HTTP as 2.4.10. Nothing was run on a device, because no emulator is installed.

## Not run
- **The replay on the owner's records** (`scripts/verify/arrival_replay.py`): it needs the owner's separate yes.
- Safari, a real phone and a screen reader.
