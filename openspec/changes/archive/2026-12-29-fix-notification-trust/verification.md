# Verification

Checked on 2026-12-29, macOS, Python from `backend/.venv`, PostgreSQL 16 in a disposable container. All data is synthetic. No model was called.

## Commands and results

| Check | Result |
| --- | --- |
| `pytest tests/ -ra` on a database migrated to V60, before the change | 2522 passed |
| `pytest tests/test_notification_trust.py` against the unfixed code | 82 failed, 31 passed, for the expected reasons |
| `pytest tests/ -ra` on the final backend code | 2678 passed, 0 failed |
| Full backend suite after `e8d13766` (separate failure beside a settled payment), in four parallel parts with one database each | 2681 passed, 0 failed, 0 skipped. A first run with files out of their normal order failed one unrelated test, because an older test file leaves a login cookie on the shared test client. In normal order it passes |
| `npm run type-check` equivalent (`tsc --noEmit`) | no errors |
| `npm run lint` | no findings |
| `npm test` | 1230 passed in 104 files |
| `npm run build` | succeeded |
| `openspec validate --all --strict` | 87 passed, 0 failed |
| `git diff --check` | clean |

An earlier `npm test` run on a heavily loaded machine had 7 failures. One was a test fixture without `counts`, now completed. The others passed when run again, and in the final full run.

## In a browser

Local API and web server on loopback, headless Chromium, Indonesian interface:

- A settled payment with a PIN reminder and a settled refund that names the failed order were recorded. A payment that did not succeed and a one-time code were ignored. The merchant with a noise word was held.
- Tinjau listed the three held notifications, and its badge agreed with the list. Recording by hand, dismissing with the keyboard and choosing a source pocket each reached the server with the intended state. The dismissed event has no transaction.
- axe reported no WCAG A or AA violation for the item, the dismiss confirmation, the record dialog, the phone list, the phone sheet and the phone dialog. There was no horizontal overflow at 1440, 390 and 320 px, and no console error.

## Log calls

Every `logger` call in `backend/app` was read. At INFO they carry identifiers, counts, durations and reason codes. One needed a change: the package name comes from the client, so a value that is not a package name is written as `invalid`. The worker's catch-all now names the exception type only.

The `market_data` logger is outside the configured loggers. It warns with a URL, a symbol and the exception text, as before.

## Not verified

- Real devices, real bank notifications, production and the container image.
- The model path for a conflicting notification with a real model. Tests use a fake provider.
- The English interface in a browser. Component tests with axe cover it.
- A screen reader.
