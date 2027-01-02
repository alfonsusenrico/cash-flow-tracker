# Design

1. **One alert, truthful wording.** With the reminder on, the question's notification replaces the recorded one in the same channel. Rejected: both alerts, which doubles the interruptions, and only the evening summary, which is what hides the question today.
2. **Ignoring it is fine.** Swiping it away changes nothing: the question stays in Tanya and in the evening summary.
3. **The list reads the review status the server already sends.** "Perlu dicek" opens the detail page, which links to Tinjau. Results without that field keep "Tercatat".
4. **After an answer, here or on the web,** the alert becomes the ordinary recorded one or disappears, as today.

## Failure behaviour
An invalid question falls back to the recorded alert, and the list shows "Perlu dicek".

## Rollback
The server change works without this one. Turning notifications off keeps every question in the app.
