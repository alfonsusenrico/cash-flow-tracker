# Ask when a payment is unclear

Approved by the owner on 2027-01-02.

## Why
When a notification names no shop, the phone announces the payment as recorded under the name of an earlier payment, while Tinjau lists the same payment as needing review. Two causes were reproduced:
- The model is asked for its best guess from earlier payments, and that guess is saved as the name, and sometimes as the merchant.
- A payment from a named shop can be flagged because its category is unsure. It gets no question, so the phone says "Tercatat" and only Tinjau knows.

## Expected Outcome
A payment is either clear and recorded quietly, or unclear and asked about, in the same way on the phone and in Tinjau. An unclear payment is named only by what the bank said, such as "QRIS BCA".

## What Changes
- A payment without a shop name never gets a name or merchant from another payment. The guess stays as an answer button.
- Every flagged payment gets a question, also when the shop is known and only the category is unsure. Phones from 1.8.0 already show it.
- Answering for a named shop teaches that shop, so the next payment there is clear.
- The phone's wording is the companion change `show-unclear-payments-as-unanswered`.

## Non-goals
Asking about payments that are clear today, changing when a repeated payment becomes automatic, renaming earlier entries, and changing the model or its instructions.

## Capabilities
Modified: `notification-record-and-flag`, `notification-purpose-questions`. No project capability is added.

## Impact
No migration. Files: notification application, purpose questions, the question card in Tinjau, and messages in both languages. Merging to `main` deploys to production.
