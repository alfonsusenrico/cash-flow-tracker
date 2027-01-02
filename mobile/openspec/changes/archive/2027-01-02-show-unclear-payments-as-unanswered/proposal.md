# Show unclear payments as unanswered

Approved by the owner on 2027-01-02. Follows the server change `ask-when-payment-is-unclear`.

## Why
While the evening reminder is on, a payment with an open question is announced as "Pengeluaran tercatat", exactly like a clear one. The owner believes it is done and finds it in Tinjau later.

## Expected Outcome
The alert of an unclear payment says that it needs an answer and has the answer buttons. Nothing extra is posted, and an unanswered one is still part of the evening summary.

## What Changes
- The one alert of such a payment reads "Perlu dijawab" with the amount, the account and what is known, plus the existing answer buttons.
- A flagged payment without a question, such as one side of a transfer, shows "Perlu dicek" in the list instead of "Tercatat".

## Non-goals
More alerts, a changed reminder time, and editing the full entry on the phone.

## Capabilities
Modified: `mobile-purpose-questions`.

## Impact
Result handling, the question notification, the list's status and strings. Part of companion 2.5.0. Releasing it needs the owner's separate instruction.
