# Verification Record: `ask-less-and-keep-names`

- **Date:** 2026-12-29
- **Revision:** `3e2b7416` on `feat/ask-less-and-keep-names`, from `origin/main` `54800f3f`
- **Data:** synthetic only. No model was called.

## Automated checks
- Backend on PostgreSQL 16 with Flyway V1 to V60, seven isolated databases: 2534 passed, 0 failed, 0 skipped.
- Frontend: 1215 passed, 0 failed. Type-check, lint and build pass. An earlier run beside the build had 3 failures from slow rendering in files this change does not touch; they passed alone and in the clean full run.
- `openspec validate --all --strict`: 87 passed, 0 failed.
- Merges without conflicts with each of the branches of pull requests 139 to 142 (text merge only, the combined tests were not run).

## Simulation (`scripts/verify/habit_simulation.py`, 200 seeds)
| Scenario | Asked, before | Asked, now | Wrong, before | Wrong, now |
| --- | --- | --- | --- | --- |
| One purpose at many amounts, those payments only | 73% | 30% | - | - |
| Same scenario, all payments | 70% | 62% | 2.2% | 2.6% |

The steady and drift scenarios change by one point or less.

## Browser (built app, headless Brave, 1440 light, 390 dark, 320 light)
- Payments sent as the phone sends them: another amount recorded with a neutral name, exactly twice the largest recorded with the settled name, one rupiah more asked, unusually large asked with the guess first and past names after it.
- Kebiasaan shows the name and the limit. A typed answer was saved word for word.
- No axe violations, overflow or console errors on Kebiasaan and Tinjau.

## Not verified
- A typed answer with the real model. The model is mocked in tests, and its prompt and schema are unchanged.
- The Android notification on a device. The suggestion format is unchanged.
- A screen reader.
