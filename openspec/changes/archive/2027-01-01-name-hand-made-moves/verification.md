# Verification

Date: 2027-01-01. Base `cf552385` plus this change. Synthetic data on a disposable PostgreSQL 16, migrated by Flyway through `V63`. `V64` was run by its test, twice, and by Flyway on top of `V63`.

| Check | Result |
| --- | --- |
| Backend tests, six parallel parts | 2,931 passed, 4 failed (below) |
| Web tests | 1,286 passed, 1 failed under load (`SentenceView.test.tsx`), passes alone |
| Web type-check, lint, build | passed |
| `openspec validate --all --strict` | passed |

## The four failing backend tests
They fail on unchanged `main` as well, because of the date they ran on.
- `test_monthly_comparison.py` (3): rows are inserted at 12:00 on the 1st, which is in the future on the morning of the 1st. All 16 tests of the file pass on this change when the rows are inserted at 00:00.
- `test_analysis_calendar_flow.py::test_current_month_lists_future_days_and_upcoming_plans`: a plan due on the 1st is still upcoming on the 1st, which the test does not expect.

## Production preview, read-only
`V64` would rename 43 entries of 22 moves. Every one has a destination to be named by.

## Not verified
- The new names in a browser.
