# Verification Record: `follow-owner-pillar`

- **Date:** 2026-12-29
- **Branch:** `fix/follow-owner-pillar`, from `origin/main` `cab92b9f`
- **Data:** synthetic only. Production was not touched.

## Results
| Check | Result |
| --- | --- |
| New tests on the unfixed code | 19 of 23 failed for the expected reasons. The other 4 cover behaviour that must stay. |
| New tests with the fix (`test_owner_pillar.py`, 25) | Passed |
| Whole backend suite on PostgreSQL 16, in four parallel parts with their own databases | 2,854 passed, 0 failed, 0 skipped |
| Flyway 10, `V1` to `V62` on an empty database | Applied |
| `scripts/verify/backup_restore_roundtrip.sh` | Passed at version 62 |
| Old and new code through a local server, model off | Old: the corrected pillar was not offered for a new phrase. New: the same phrase was recorded with it without a question, and a new "bubur" phrase was offered it in the same category. |
| `openspec validate --all --strict` | Passed |

`V62` was tested on rows left as the old version leaves them: the latest correction wins, a second run writes nothing, transactions stay identical, and transfers, undone captures, undone corrections, phrases answered later and other owners are left alone.

## Behaviour to know
- One corrected entry is enough for an item while no other entry of that item and category disagrees.
- Linking a typed entry as a transfer now also drops the automatic memory of its phrase, as already happens for notifications. The owner's own memory stays.

## Not run
- Frontend checks: nothing in the frontend changed.
- A real model: the tests use a mocked one.
- `V62` against production data: how many phrases it will teach is unknown.
