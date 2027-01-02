# Verification

Tested on 2027-01-02 on branch `feat/phone-tinjau-sync`, on top of `feat/paylater-from-set-aside`. All data is synthetic. No AI call was made.

| Check | Result |
| --- | --- |
| New API tests | 13 passed: same result as the single request and in the order asked, questions answered since, unknown and foreign ids, repeated ids, companion 1.7.0 and 1.8.0, 0 and 101 ids and a value that is not an id (422), 100 ids, one unreadable event, no login (401), the published contract |
| Backend tests, whole suite on `V65` | 3,123 passed, 0 failed |
| Web tests, whole suite | 1,378 passed, 0 failed. No web file changed |
| Type-check, lint and production build | passed |
| `openspec validate --all` | 91 passed |

The request reads each event in its own short transaction, not in one query for all as first designed. The design says why.

## With the phone's code
The companion's own check ran against this backend. See `mobile/openspec/changes/check-answers-before-asking/verification.md`.

## Not verified
Production, and the response time with the owner's number of notifications.
