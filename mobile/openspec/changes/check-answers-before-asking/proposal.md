# Check answers before asking

Approved by the owner on 2027-01-02. Written on 2027-01-02. Uses the server change `serve-results-in-one-request`.

## Why
An answer given on the phone reaches the web at once. An answer given on the web reaches the phone only when the phone asks. It asks about each question separately, one after another, and less and less often, up to 12 hours apart. The evening reminder counts the phone's own list without asking first. So the owner is reminded of questions they already settled in Tinjau, opens the app, and watches them disappear one by one.

## Expected Outcome
The phone never reminds about something already settled on the web while it is online. Opening the app shows the right list at once.

## What Changes
- All open items are checked in one request: when the app opens, before the evening reminder, and every hour.
- The evening reminder counts after that check, and stays silent when nothing is left.
- An alert whose question was settled on the web disappears at the next check.
- While the check runs on opening, Tanya says "Mengecek jawaban dari web" for at most 3 seconds instead of showing questions that may be settled.

## Non-goals
Push messages through Google, a permanent connection, and changes to how answers are sent.

## Capabilities
Modified: `mobile-purpose-questions`, `mobile-notification-completion`.

## Impact
Question refresh, the evening reminder, the hourly work, Tanya and strings. Part of companion 2.5.0. Releasing it needs the owner's separate instruction.
