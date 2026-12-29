# Proposal: Keep Deleted Notifications Deleted

- **Status:** Approved by owner on `2026-12-29`
- **Branch:** `fix/companion-deleted-notifications` (from `origin/main` `f08eaa37`)

## Why
"Hapus dari aplikasi" hides a notification on the phone and leaves the tracker alone. Reading the code on 2026-12-29 showed two rare ways a deleted notification comes back:

1. **Deleted while a server reply is on its way.** The reply writes its status over the deleted mark, so the row returns to the list and may post an alert. A saved offline answer that is delivered after the deletion does the same.
2. **Still in the notification drawer after three days.** The phone forgets a deletion three days after the notification was posted. When Android reconnects the listener, it reads the drawer again and captures the notification as new. One that was never sent can then be sent and recorded, although the owner deleted it.

The current specs also do not say that a deleted notification is neither sent nor captured again.

## Expected Outcome
- A deleted notification stays deleted unless the owner taps "Urungkan".
- A notification deleted before it was sent never becomes a transaction, for as long as the phone remembers it (90 days).
- "Urungkan" still brings the row back, with the tracker's current result.

## What Changes
- A server reply or a failed check no longer changes a deleted row.
- "Urungkan" asks the tracker for the current result, or sends the row if it was never sent.
- The phone remembers a deletion for 90 days instead of 3. After 3 days it erases the notification's text, amount and stored result, and keeps only what it needs to recognise the notification again.

## Non-goals
- Recalling a notification that was already being sent when it was deleted. The tracker may have recorded it, and that record stays.
- Notifications the server ignored and the owner did not delete.
- Deletions the phone has already forgotten before this version is installed.
- Any server, web or wording change.

## Capabilities
### Modified Capabilities
- `companion-interface`: deleted rows stay deleted, undo reads the current result.
- `notification-capture`: how long a deletion is remembered and what is kept.

## Impact
- `NotificationDao.kt`, `NotificationResults.kt`, `NotificationSubmission.kt`, `PurposeAnswers.kt`, `SenderReplyDelivery.kt`, `CompanionViewModel.kt`, and their tests.
- No Room migration, no new permission, no API change.
- The owner has to install a new companion version. Rollback: install the previous version. Rows whose text was erased stay hidden there and are removed by its own cleanup.
