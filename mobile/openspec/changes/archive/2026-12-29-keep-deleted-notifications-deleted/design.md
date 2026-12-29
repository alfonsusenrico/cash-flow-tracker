# Design

## Context
- Deleting sets `processing_status = 'dismissed'` and keeps the row, so its unique `payload_hash` and its posting identity (`package_name`, `notification_key`, `content_fingerprint`, `notification_when`) block a second capture.
- `NotificationResults.consume` calls `saveCompletion`, which writes the status by row ID without looking at the deleted mark. `updateCheckFailure` does the same after a failed check. All send, poll and answer paths end in these two.
- `pruneIgnoredBefore` removes deleted rows 3 days after `post_time`. `pruneLocalOnlyBefore` removes deleted kept rows after 7 days, and `pruneResolvedKeepLatest` can remove them earlier.
- `onListenerConnected` captures everything in the drawer, whatever its age.
- The server answers a repeated `payload_hash` with the stored event and records nothing new.

## Decisions

### D1: A deleted row ignores server replies
Inside its transaction, `consume` checks the current row. If it is deleted, `consume` writes nothing, posts nothing and reports the reply as handled, so the caller neither retries nor schedules a check. `updateCheckFailure` skips deleted rows in its `WHERE` clause. A saved answer that the server refuses is settled without posting its state, because that notification belongs to the deleted row.
- Rejected: a separate `hidden_at` column. It is a cleaner model, but it needs a Room migration and a change in every list, queue and prune query for the same result.
- Rejected: storing the reply and keeping only the status. Undo would then restore a status that does not match the stored result.

### D2: Undo reads the truth from the tracker
"Urungkan" writes the row back as it was before the deletion, then starts a refresh when it has an event ID, or a send when it does not. A reply skipped under D1 is fetched again, and the repeated send is safe because the server recognises the `payload_hash`. Because D1 keeps everything but the clean-up away from a deleted row, writing it back loses nothing and also returns text the clean-up erased in the few seconds before the undo. Offline, the row shows its earlier status until the next sync. A kept row is restored only, because it is never sent automatically.

### D3: Remember deletions for 90 days, without their content
Three days after `post_time` a deleted row loses its title, texts, extras, amount, counterparty, note, stored result and pocket options. Its hashes, key, package, times and IDs stay, which is all the duplicate check uses. After 90 days the row is removed. A row with an answer still waiting to be sent is left alone until that answer is accepted or refused.
- Deleted rows are left out of the other two cleanups, and out of the 1000 rows that `pruneResolvedKeepLatest` counts, so they do not push out visible history.
- Rejected: keeping the full row longer. It would hold text the owner asked to delete.
- Rejected: ignoring old drawer notifications at reconnect. It would lose real payments that arrived while the listener was off.
- Rejected: never removing the row. A restart empties the drawer, so 90 days covers ordinary use and the table stays bounded.

## Risks
- A phone that runs for more than 90 days with the same notification in its drawer can still capture it again.
- A notification deleted during its send may be recorded in the tracker without showing on the phone. The owner sees and can delete it on the web.
