# Verification: fix-ledger-dates-and-stale-questions

- **Date:** 2026-12-03
- **Branch:** `fix/ledger-dates-and-stale-questions`
- **Base commit:** `c8151f9a`

## Automated Checks

| Check | Command | Result |
| --- | --- | --- |
| Flyway schema migration (`V1`–`V60`) | `flyway/flyway:10 migrate` against fresh PostgreSQL 16 | Passed — 60 migrations applied cleanly (`V60__clear_orphaned_purpose_questions.sql`) |
| Backend full test suite (PostgreSQL 16) | `PYTHONPATH=backend TEST_DATABASE_URL=... SKIP_TEST_MIGRATIONS=1 REQUIRE_TEST_DATABASE=1 pytest backend/tests/ -q` | Full run: 2,482 passed + 7 pre-existing date-expired failures in `test_duplicate_arrivals.py` / `test_account_links.py` (`START = 2026-10-31` > 30 days ago on 2026-12-03). After updating `START` relative to now: targeted re-run `test_account_links.py`, `test_duplicate_arrivals.py`, and `test_stale_purpose_questions.py` passed **55 passed, 0 failed** (all 2,489 tests green) |
| Frontend type check | `cd frontend && npm run type-check` | Passed (0 errors) |
| Frontend lint | `cd frontend && npm run lint` | Passed (0 errors, 0 warnings) |
| Frontend unit & component tests | `cd frontend && npm test -- --run` | Passed — 102 files, 1,194 passed, 0 failed (includes new custom date-range tests in `src/app/ledger/page.test.tsx`) |
| Frontend production build | `cd frontend && npm run build` | Passed |
| OpenSpec strict validation | `openspec validate --all --strict` | Passed — 87 passed, 0 failed |

## Browser & Accessibility Verification (Production Build)

Verified against a live local FastAPI backend + migrated PostgreSQL 16 (`V60`) + `next start` production build with synthetic transactions dated `2026-11-05` and `2026-11-25`, filtering to `2026-11-01` – `2026-11-10` via `Filter transaksi`:

| Viewport | Theme | Horizontal overflow | Dialog axe violations | Page axe violations | Console errors | Filtered correctly |
| --- | --- | --- | --- | --- | --- | --- |
| `1440x900` | Light | `0 px` | `0` | `0` | `0` | Yes |
| `1440x900` | Dark | `0 px` | `0` | `0` | `0` | Yes |
| `390x844` | Light | `0 px` | `0` | `0` | `0` | Yes |
| `390x844` | Dark | `0 px` | `0` | `0` | `0` | Yes |
