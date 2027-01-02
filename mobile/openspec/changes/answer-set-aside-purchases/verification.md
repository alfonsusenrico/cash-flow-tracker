# Verification Record: `answer-set-aside-purchases`

- **Date:** 2027-01-02
- **Branch:** `feat/paylater-from-set-aside`, on top of `feat/record-known-salary`. It contains the phone part of `show-unclear-payments-as-unanswered`.
- **Data:** synthetic only.

## Checks
| Check | Result |
| --- | --- |
| `testDebugUnitTest`, whole suite | 719 run, 0 failed, 6 skipped |
| `lintDebug` | passed, 0 errors |
| `assembleDebug` | passed, version 2.5.0 |
| `openspec validate --all` in `mobile/` | 12 passed |

- **Question:** a valid one is kept, and one that does not fit its move (amount, account, type, identifiers) is refused with its reason while the move stays recorded.
- **Answers:** one saved offline is sent once. A partial answer brings the question for the rest. An answer given on the web closes the saved one without sending it. A refusal says why, and the question can be answered again.
- **Evening reminder:** while it is on, the move alerts as recorded and its question is counted. While it is off, the question is prompted at once.
- **TalkBack labels:** each answer names the purchase, and for a recorded one also its date and amount. "Bukan belanja" is never read as the suggestion. Checked through the semantics tree in tests, not by ear.

## Against a local server
The server's replies were read over HTTP as companions 2.5.0 and 2.4.10. The fields match what the phone validates. A move captured by 2.4.10 carries no question for the phone and still appears in Tinjau. Too large an amount returns 422, a repeated answer 200, and a question answered elsewhere 409, which the phone shows, accepts and closes in its tests.

## Found and fixed on the way
- A recorded purchase showed its weekday ("sudah dicatat Senin, 28 Sep"). It now shows "28 Sep".
- An older test called a broadcast receiver directly, and its error failed whichever test ran next. It now sends a real broadcast.

## Not run
- **A real phone or emulator:** no emulator is installed, and nothing was installed on the owner's phone.
- **Screen reader by ear.**
