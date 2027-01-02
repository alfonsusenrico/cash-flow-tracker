# Design

1. **POST with a list of ids.** 100 ids do not fit reliably in a URL, and ids stay out of access logs. The call changes nothing the owner can see.
2. **One query, same result code.** Each result comes from the function the single request uses, so the two can never differ. The version rules for older companions stay in that function.
3. **Missing ids are listed, not refused.** One deleted event must not stop the other results. The phone treats a missing id as it treats a 404 today.
4. **Limits:** 1 to 100 ids, duplicates answered once, and the existing authentication of the companion.

## Failure behaviour
An unreadable event is listed under `failed` with a code, and the rest are returned.

## Rollback
Companions fall back to single requests when the endpoint answers 404 or 405.
