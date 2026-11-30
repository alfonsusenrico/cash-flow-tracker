# Verification: fix-balance-adjustment-ledger-kind

- **Date:** 2026-11-30
- **Branch:** `fix/balance-adjustment-ledger-kind`
- **Base commit:** `6aa998c3`

## Automated Checks

| Check | Command | Result |
| --- | --- | --- |
| Backend full test suite (PostgreSQL 16, Flyway v59) | `PYTHONPATH=backend TEST_DATABASE_URL=... SKIP_TEST_MIGRATIONS=1 REQUIRE_TEST_DATABASE=1 pytest backend/tests/ -q` | Passed — 2,486 passed, 0 failed, 0 skipped (includes 2 new tests in `backend/tests/test_balance_adjustment_ledger.py`) |
| Frontend type check | `cd frontend && npm run type-check` | Passed (0 errors) |
| Frontend lint | `cd frontend && npm run lint` | Passed (0 errors, 0 warnings) |
| Frontend unit & component tests | `cd frontend && npm test -- --run` | Passed — 102 files, 1,193 passed, 0 failed (includes new tests in `rows.test.tsx`, `TransactionDialog.test.tsx`, `ledger/page.test.tsx`) |
| Frontend production build | `cd frontend && npm run build` | Passed |
| OpenSpec strict validation | `openspec validate --all --strict` | Passed — 87 passed, 0 failed |

## Browser & Accessibility Verification (Production Build)

Verified against a live local FastAPI backend + migrated PostgreSQL 16 + `next start` production build with a synthetic owner (1 expense, 1 paired movement, 1 reconciled `+Rp 16` balance adjustment on `Jago · Main Pocket`):

| Viewport | Theme | Horizontal overflow | Pindah saldo count | Page axe violations | Dialog axe violations | Console errors | Edit dialog opens |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `1440x900` | Light | `0 px` | `1` | `0` | `0` | `0` | Yes (`Ubah transaksi`) |
| `1440x900` | Dark | `0 px` | `1` | `0` | `0` | `0` | Yes (`Ubah transaksi`) |
| `390x844` | Light | `0 px` | `1` | `0` | `0` | `0` | Yes (`Ubah transaksi`) |
| `390x844` | Dark | `0 px` | `1` | `0` | `0` | `0` | Yes (`Ubah transaksi`) |

Confirmed on every viewport and theme:
- Balance adjustment displays `Penyesuaian Saldo`, `Penyesuaian saldo`, `Jago · Main Pocket` (desktop), and neutral `+Rp 16` without `.c-transfer` or `"Pasangan belum ditemukan"`.
- Opening the row shows `Jenis: Penyesuaian saldo` with single-account facts (no `Status pasangan`), and clicking `Ubah` opens `Ubah transaksi`.
