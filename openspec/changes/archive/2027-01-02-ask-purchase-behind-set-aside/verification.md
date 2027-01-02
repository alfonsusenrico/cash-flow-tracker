# Verification

Tested on 2027-01-02 on branch `feat/paylater-from-set-aside`, on top of `feat/record-known-salary`, `feat/learn-arrival-sources` and `fix/ask-when-unclear`. All data is synthetic. No AI call was made.

| Check | Result |
| --- | --- |
| Backend tests, whole suite, PostgreSQL 16 at V65 | 3,110 passed, 0 failed |
| Web tests, whole suite | 1,377 passed, 1 timed out at 5 seconds while the computer was busy (`layout.test.tsx`, not changed here). That file passed on its own |
| Type-check, lint, production build | passed |
| `openspec validate --all` | 94 passed. With `--strict`, three older specs have a requirement over 500 characters: follow-up |

## Capture eval
The prompts, model and model settings are unchanged, so the live eval was not required and not run. The offline tests of the capture benchmarks are part of the backend suite. The shared reading and recording code was split into smaller functions, which the existing capture tests cover.

## In the browser (Chromium, production build)
Viewed in Indonesian and English, light and dark, at 390 and 1280 px, in the four pairings id-light-1280, id-dark-1280, en-dark-390 and en-light-390.

- The account form shows the setting with its explanation, and the account window names the pocket. Clearing it saves and closes the open purchase questions.
- A move of the exact amount of one recorded purchase is linked without a question, and both windows show the link.
- A move of Rp48.000 beside a purchase of Rp48.056 asks, with that purchase first. The key 1 answers it.
- "bensin 30rb" for a move of Rp75.000 records Rp30.000, and the question continues with "Sisanya belanja apa? Rp45.000". "Bukan belanja" closes it.
- "Bukan untuk belanja ini" separates a match, and Tinjau asks again.
- No page scrolls sideways, and axe finds no serious problem. It first found the separate link too small to tap; the link is now 44 px high.

## Not verified
Safari, a real phone, a screen reader, and the reading of typed answers by the real model.
