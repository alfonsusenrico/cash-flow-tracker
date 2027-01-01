# Proposal: Forms That Record What Was Meant and Keep What Was Typed

> Approved by owner: 2027-01-01 ("yes, approve the plan"), as step 1 of six. Accepted by owner: 2027-01-01

## Why
An audit of about 30 web forms found ways to record wrong money or lose typed values without any message.
- Amount fields drop every character that is not a digit. A pasted "25.000,00" becomes 2.500.000 and a typed "1,5jt" becomes 15.
- Without a connection, saving waits forever on "Menyimpan…". Cancelling does not stop it: the entry is saved on reconnecting, and its success closes whatever form is open then.
- Esc, a tap outside, or a text selection dragged past the edge closes a filled form at once.
- The debt payment dialog's main button records a second payment even when the payment is already in the list above it.

## Expected Outcome
An amount is either read as the owner meant it or refused with an example. A filled form closes by accident only after asking. A save that fails says so. Linking a payment that is already recorded is the obvious choice. The name is easy to reach.

## What Changes
- One shared amount field for every rupiah input. It reads pasted amounts, "rb", "ribu", "k", "jt" and "juta", drops cents, and refuses an unclear amount.
- Closing a changed form with Esc, the close button or a tap outside asks first. "Batal" closes at once. Dragging out of a dialog no longer closes it.
- Saving fails at once without a connection, with the values kept. An entry that finishes saving after its form was closed is announced and closes nothing else.
- "Pembayaran: {name}" shows either the recorded expenses or the manual form, never both with one button.
- The name moves next to the amount in Catat and to the top in Ubah transaksi.
- An account with a default pocket shows that pocket's balance as its choice, the same one the line under the amount uses.
- On a phone, a plan's form replaces the plan list instead of opening under it.
- Goal, debt, plan, buy and top-up forms mark the field that needs fixing.

## Non-goals
- No offline queue: an entry made without a connection is not saved later by itself.
- No drafts kept after a form is closed.
- No server change.

## Capabilities
- Modified: `accessible-financial-input-forms`, `financial-goals-tracker`, `automated-transactions`

## Impact
Web app only. No migration, API or companion change.
