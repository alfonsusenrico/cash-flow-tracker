# Answer set-aside purchases on the phone

Approved by the owner on 2027-01-02. Depends on the server change `ask-purchase-behind-set-aside`.

## Why
The server can ask what was bought when money moves into the set-aside pocket, but installed companions reject a question on a move. The owner is holding the phone when the move happens, so the phone is the handiest place to answer.

## Expected Outcome
A captured move into the set-aside pocket shows "Belanja apa?" in Tanya with the amount, buttons for likely purchases, a text field and "Bukan belanja". It works offline and never interrupts.

## What Changes
- The companion reads the `set_aside_purchase` question on a recorded move, from version 2.5.0.
- It waits with the other light questions and is part of the evening summary.
- Answers use the existing stored replies, retries and undo.

## Non-goals
Choosing the set-aside pocket on the phone, new notification sounds, and changes to other questions.

## Capabilities
Modified: `mobile-purpose-questions`.

## Impact
Question validation, Tanya, the stored replies and strings. Room changes only if a stored field is missing. Releasing 2.5.0 needs the owner's separate instruction.
