# Verification

Tested on 2027-01-02 on branch `feat/phone-tinjau-sync`, on top of `feat/paylater-from-set-aside`. All data is synthetic.

| Check | Result |
| --- | --- |
| Unit, worker and screen tests, whole suite | 747 run, 0 failed, 6 skipped. The skipped tests need a local backend |
| `lintDebug` | 0 errors, 53 warnings |
| `assembleDebug` | passed |
| `openspec validate --all` in `mobile/` | 11 passed |

## What the new tests cover
- **One check:** four settled questions make one request and the list goes from four to none without a step between. Settled, open, unknown and unreadable items in one answer. A row deleted or answered while the request runs. An unsent answer to a settled question. 401, 403, 422, 429, 503, unreadable answers and no connection change no row. 404 and 405 check one at a time.
- **Opening:** a fast, a slow (more than 3 seconds) and an absent tracker, and coming back within a minute.
- **Typing:** the card stays on Beranda and in Tanya with its text, nothing is sent, and the text continues between both screens. An answer that was sent is not shown as settled on the web.
- **Reminder and hourly work:** nothing left, one left, offline, more than 10 seconds, reminder off, and a refused key.

Two safeguards were removed on purpose to see a test fail: keeping the newer state of a row, and starting a field from the remembered text.

## Against the local backend
A temporary test, not committed, ran the companion's code against the backend of this branch with invented data. Six questions were open on the phone. Five were answered the way Tinjau answers them. One request (215 ms) brought every row to the state the server holds: four closed, one left open, and one with the new question that its answer led to. The reminder then said two questions.

## Pictures
The waiting card and the settled card were drawn in light and dark, the settled card also at double text size. Nothing was cut off.

## Not verified
No emulator is installed, so the emulator check of task 3.1 was replaced by the check above. A real phone, TalkBack, and how punctually Android runs the hourly work in battery saving were not checked.
