# Verification Record: `fix-money-integrity`

- **Date:** `2026-12-29`
- **Branch / Base Revision:** `fix/money-integrity` from `origin/main` (`54800f3f`)
- **Revision tested:** backend `569c3b85`; web `3161a1d0` (no web change since).
- **Environment:** Disposable local PostgreSQL 16 (`postgres:16-alpine`), Flyway 10, Python 3.12, synthetic data only. The machine was heavily loaded by unrelated work (load average up to 190).

## Tests That Failed First
- Trade reversal: 13 failed, 2 passed before the fix (units stayed on the position).
- Holding valuation: 16 failed before the fix (a sold-out position was worth one unit).
- Reimbursement links after a recategorise: 7 failed before the fix (some first runs failed on fixture mistakes, corrected before the fix).
- Retries and reconciliation against an export of the base code: 20 failed, 8 passed (unique violations and `200` where `409` is expected).
- Web retry and valued-account tests against an export of the base code: 8 failed, 87 passed. Two of the 8 are existing payload assertions that now include the retry identifier.

## Checks Executed
1. **Flyway:** PASS. `V1`–`V61` applied to an empty database (61 migrations), and `V61` applied to a database already at `V60`.
2. **Full backend suite** (`python -m pytest tests/ -ra -q` with `REQUIRE_TEST_DATABASE=1`): PASS, 2599 passed, 0 failed, 0 skipped on a fresh database. An earlier full run had 2 failures and 2597 passes; both failures were mocked rows in `test_transactions.py` that did not match the new replay lookup. The mocks were corrected and their assertions kept.
3. **Frontend type check and lint:** PASS.
4. **Frontend tests** (`npm test`): PASS, 106 files, 1224 tests. An earlier run at load average 190 had 6 failures in 5 files, mostly the 5-second limit; the same revision passed twice afterwards, once with a longer limit and once with the default.
5. **Frontend build:** PASS.
6. **`openspec validate --all --strict`:** PASS, 87 passed, 0 failed.
7. **`git diff --check`:** PASS.

## Browser Check
Production web build of this branch merged with the three other fix branches, a local API on a database migrated to `V61`, synthetic data, Brave headless at 1440 and 390 px. 20 checks passed, 0 failed:
- A purchase whose replies were lost was saved once. The browser itself resent it (8 requests at 1440 px, 2 at 390 px), and saving again used the same identifier.
- Deleting that purchase restored the units, the average price and the cash balance.
- A valued holding has no "Sesuaikan saldo" in its menu and is not listed in the batch dialog.
- axe found no violation in the trade and batch dialogs, with no horizontal overflow and no console error.

## Not Run and Why
- In a real browser, only the flow under "Browser Check" was run. Top-up, debt payment, movement and manual entry retries are covered by component tests.
- `V61` on real data, and how many existing links or trades it affects: production is out of scope for this branch.
- The CI jobs for Compose and backup scripts: no file they cover was changed.
- Companion build: unchanged. It has no own wording for `broker_units_exceeded` and falls back to its general text.

## Known Limits
- Trades recorded before `V61` have no stored units, so deleting them is refused.
- Average prices are whole rupiah, so removing an earlier purchase can differ by rounding.
- Deleting a sale after a later purchase returns the units and keeps the current average.
