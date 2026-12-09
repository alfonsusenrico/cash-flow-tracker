# Verification Record: `fix-refund-parsing-and-self-redaction`

- **Date:** `2026-12-09`
- **Branch / Base Revision:** `fix/refund-parsing-and-self-redaction` from `origin/main` (`51ae88cd`)
- **Environment:** Disposable local PostgreSQL 16 (`postgres:16-alpine`), Flyway 10 (`V1`–`V60` migrated cleanly, `Schema version: 60`), Python 3.12.13 (`requirements-dev.txt`, `pytest 9.0.3`), synthetic test data only.

## Checks Executed
1. **Flyway migrations (`V1`–`V60` on fresh PostgreSQL 16):**
   - **Result:** PASS — `Successfully applied 60 migrations to schema "public", now at version v60` (`Schema version: 60`).
2. **Targeted new regression suites (`pytest tests/test_refund_parsing.py tests/test_self_redaction_roundtrip.py -ra`):**
   - **Result:** PASS — `20 passed` (`13` in `test_refund_parsing.py`, `7` in `test_self_redaction_roundtrip.py`), covering ShopeePay/Shopee main app settled refunds quoting payment wording, English refunds, fallback refunds, pending/failed/submitted-request refund rejection, legacy companion `expected_direction="out"` conflict safety, ordinary payment preservation, and outbound `[SELF]` privacy + local span restoration across purpose answers, text captures (including tags and item groups), and history suggestions.
3. **Full backend test suite (`SKIP_TEST_MIGRATIONS=1 REQUIRE_TEST_DATABASE=1 python -m pytest tests/ -ra`):**
   - **Result:** PASS — `2509 passed, 0 failed, 0 skipped` (1 pre-existing `passlib` `crypt` deprecation warning).
4. **OpenSpec & diff hygiene:**
   - `openspec validate --all --strict`: PASS — `87 passed, 0 failed`.
   - `git diff --check`: PASS.
   - Privacy scan (`git status --porcelain -uall` scanned for personal names/domains/real amounts): PASS — 0 leaks.

## Not Run and Why
- Frontend build/tests: unchanged by this backend-only change (will still run automatically in CI on PR).
- Production database/deployment: out of scope until owner merges and triggers the designated pipeline.
