# Proposal: Split a Bill From a Photo and Send It on WhatsApp

> Approved by owner: 2026-12-29, including one run of made-up bill images through OpenAI from the production server

## Why
The owner often settles shared bills for a group, sometimes as the one who paid and sometimes not. Working out who owes what, with tax, service and discounts, and then writing to each person is manual work today.

## Expected Outcome
On a new "Split bill" page the owner uploads photos of a bill, checks what was read, assigns items to people, chooses who paid and where they want the money, and sends the result on WhatsApp from their own number, either as one message to a group or one by one. Every rupiah of the bill is accounted for.

## What Changes
- **New page `/split-bill`**, listed after "Target & Tagihan", on the web at desktop and phone widths.
- **Reading photos:** up to 5 photos per bill are read by the OpenAI model already in use. The owner checks and corrects the result, or types the bill by hand.
- **Splitting:** items are assigned to one or more people. Code, not the model, computes each share, including tax, service, discounts and other fees.
- **People and payment details** are saved for next time: name, WhatsApp number, and bank accounts or e-wallets.
- **Sending:** the owner picks "Satu pesan ke grup" or "Satu per satu". Both open WhatsApp with the message ready, and the owner taps send. A copy button covers everything else.
- **Repayment tracking, only when the owner paid:** the bill can point to the owner's expense, and arriving transfers are suggested as someone's repayment.

## Decided with the owner on 2026-12-29
- Not tied to the cash flow: a bill changes no transaction or balance by itself, and anyone can be the payer.
- No official WhatsApp business API, and no unofficial or automated sending.
- Bill photos may go to OpenAI.
- Only the owner operates it. Friends need no account and see no page.

## Non-goals
- No sending without the owner's tap, no proof of delivery, and no reminders.
- No tracking and no debt record when someone else paid.
- No companion change. A shortcut in the phone app is a later change.
- No part payments, several payers, foreign currency or group memory.
- No PDF bills.

## Capabilities

### New Capabilities
- `split-bills`: reading, splitting, sending and tracking shared bills.

### Modified Capabilities
- `executive-sidebar-layout`, `tactile-pulse-ui`: the new page in the sidebar and in "Lainnya".

The project's `Capabilities:` in `AGENTS.md` do not change. `llm`, `money` and `personal-data` already apply, and their standards are covered in the design.

## Impact
- **Backend:** new router and services, one provider method, one prompt, a photo clean-up in the existing background loop.
- **Database:** migration `V63`, new tables and one new index on `transactions`.
- **Frontend:** new page and components, messages in English and Indonesian.
- **Cost:** OpenAI use grows with each photo read, limited to 30 reads a day per account.
- **Delivery:** built and tested locally. Merge and production release remain the owner's.
