# Design: Split a Bill From a Photo and Send It on WhatsApp

## Context
The app has photo validation and storage for receipts, an OpenAI provider with strict JSON output but no image input, and links from a reimbursement to the expense it repays. It has no page for shared bills and no contact list. OpenAI documents image input for the model in use, `gpt-6-luna`.

A WhatsApp click-to-chat link opens a chat, or a chat picker when it has no number, with the text filled in. The person must tap send. WhatsApp reports nothing back.

## Goals and non-goals
Goals: shares that always add up, a result the owner checks before anyone sees it, and two ways to send. Non-goals are in the proposal.

## Decisions

### D1. A separate area inside this app
New tables and a router under `/split-bills`, using the existing login. Nothing in the ledger reads them. Every account has the page and sees only its own bills.

*Rejected:* a separate app. Login, photo handling, the AI connection and releases would all be built twice.

### D2. Data (`V63`)
| Table | Holds |
| --- | --- |
| `split_people` | name, WhatsApp number (optional), bank accounts and e-wallets, `is_self` (one per account), archived |
| `split_bills` | title, date, printed total, payer, copied payment details, linked expense (optional), message language, version |
| `split_bill_lines` | name, quantity, amount |
| `split_bill_charges` | kind (tax, service, delivery, discount, other), label, signed amount, how it is spread |
| `split_bill_members` | person, copied name, paid by hand at, repaying transaction, message opened at |
| `split_line_shares` | line, member, weight |
| `split_bill_photos` | path, uploaded at |
| `split_bill_reads` | one row per read: outcome, model, tokens, times. Never content |

Amounts are whole rupiah in `BIGINT`. Foreign keys include the owner, so a bill cannot use another account's person or transaction. Names and payment details are copied into the bill, so an old bill keeps what was sent.

The page saves the whole bill with `PUT` and its version. An outdated version gets 409 and changes nothing.

### D3. Reading photos
- The browser turns and shrinks each photo to at most 2,200 px before upload. The server validates it again, applies its rotation, removes metadata such as location, and stores WebP.
- JPG, PNG and WebP, up to 5 photos, one per request within the current 10 MB limit.
- One read sends all photos together, so one bill over several photos is read once.
- The model returns lines (name, quantity, amount after that line's own discount), charges, printed total, date, shop name, and whether tax is already included in the prices. It returns no split and no sums.
- Strict JSON output, validated in code. Amounts are whole rupiah, at most 100 lines and 20 charges. An unusable reply is reported and nothing is stored from it.
- No database connection is held during the call. The limit is 45 seconds, inside the proxy's 60. There is no automatic retry. One read runs per bill at a time, and at most 30 a day per account.
- Text in the photo is data. It cannot reach a tool, a link or the ledger. Prompt, photos and replies are never logged, only model, tokens, duration and outcome.
- Reading again asks first when the bill already has lines, because it replaces them.

With AI off or failing, the owner types the bill.

*Rejected:* reading text on the server without AI. Indonesian receipts vary too much in layout and print quality.

### D4. The owner's check
The page shows the photos beside the lines. Lines and charges must equal the printed total. Otherwise the page shows "Selisih Rp X" and sending is blocked until the owner corrects a line, or taps to add the difference as another charge or to use the sum. Nothing is adjusted silently. Without a printed total, the sum is the total and the page says so.

Tax that is already in the prices is shown as included and never added again.

### D5. The split is computed in code
1. Each line is divided over its members by weight. The default weight is 1, and "3 es teh" can give one person 2.
2. Tax, service and discounts are spread by what each person ordered. Delivery and other fees are spread equally. Each charge can be switched to the other way.
3. Shares use exact fractions. Everyone except the payer is rounded down to the rupiah, and the payer's share takes the rest. When the payer has no items, the rest is given out one rupiah at a time to the largest fractions.
4. The shares must equal the bill total, or the server refuses to save the result.

A line without named people belongs to everyone in the bill, so an equal split needs no assignment. The page saves each change and shows the server's figures, so there is one calculation.

The payer need not share the bill.

*Rejected:* a second calculation in the browser, and letting the model split or add. Money figures belong to code in this project.

### D6. Sending
The owner picks the way at the last step, and the choice is remembered:

- **Satu pesan ke grup:** one message with each person's items and total, and who to pay and where. It opens `https://wa.me/?text=…`, where the owner picks the group.
- **Satu per satu:** a list of people with an own message each, opened with `https://wa.me/<number>?text=…`. After opening one, that person shows "Dibuka 14.30" and the next is highlighted. The payer gets a summary of who owes what when that is not the owner. The owner's own row gets no message.

The page says "Dibuka", never "Terkirim", because WhatsApp does not report it. "Salin pesan" is always available, which also covers messages too long for a link.

Messages are built in code from the bill, in Indonesian or English as chosen per bill, starting from the account's language. They list the person's items, their part of the fees, their total, the payer and the payment details.

Numbers are stored as international digits: `0812…` becomes `62812…`. A number is needed only for "Satu per satu", and the app cannot know whether it is on WhatsApp.

Links open only from the owner's tap, one per tap. Nothing presses send.

### D7. Repayment tracking
Available only when the payer is the owner.

- The owner may link the bill to one of their expenses. Expenses of the same amount within 3 days are offered first. Linking changes nothing in the ledger.
- For each unpaid person, incoming transactions from the bill's date to 60 days after are suggested when the amount equals the share, or when the person's name appears in it and the amount is within 10%. Transfers between own accounts and transactions already used are left out.
- Nothing is marked by itself. Accepting a suggestion marks the person as paid. When the bill has a linked expense, the same dialog says that the transaction will also be filed under "Patungan & Ganti Uang" and linked to that expense, through the existing owner-edit and link functions, in one database transaction. A transaction that already repays something else is left as it is.
- "Tandai lunas" marks a payment in cash by hand. Both can be undone. Undoing removes the link it made and keeps the category.
- When a repaying transaction is deleted, the person is unpaid again.

### D8. Photos and deletion
Photos are private files, served only to the signed-in owner. The existing background loop deletes them 30 days after upload. The bill stays. Deleting a bill deletes its photos at once and never touches a transaction. A person used in a bill is archived instead of deleted.

### D9. The page
- **List:** newest first, each with title, date, total, payer and progress such as "2 dari 4 lunas" when tracking applies. "Foto tagihan" is the one primary action.
- **Bill:** one page with a usable result from the start, because each required answer is one more hassle. The owner asked for this on 2026-12-29, and it replaces the four steps planned first.
  - "Foto tagihan" creates the bill, uploads and reads in one go. Typing by hand is the other way in.
  - The owner is the payer and the first person, and everything is shared equally until changed.
  - The last group is one tap. A new person needs a name only.
  - A WhatsApp number is asked for beside the person, only for "Satu per satu". Payment details are asked for once and remembered with the payer.
  - An account typed but not stored holds sending back, and is stored on leaving its fields.
  - Changes save themselves, in order. A newer version elsewhere stops saving and offers to reload.
- **Items on a phone:** each item shows its people as named buttons of at least 44 px, with a fixed bar of running totals. **On a desktop:** items on the left and each person's total on the right.
- Existing tokens and shared components only. Meaning is never shown by colour alone.

## API
All routes need a browser session, and an unknown or foreign id gives 404.

| Route | Does |
| --- | --- |
| `GET/POST /split-bills`, `GET/PUT/DELETE /split-bills/{id}` | list, create, read, save, delete |
| `POST /split-bills/{id}/photos`, `GET/DELETE …/photos/{photo}` | photos |
| `POST /split-bills/{id}/read` | read the photos |
| `GET /split-bills/{id}/messages` | the messages and links for both ways |
| `POST /split-bills/{id}/members/{member}/opened`, `…/paid`, `DELETE …/paid` | progress |
| `GET /split-bills/{id}/repayments` | suggested transactions |
| `GET/POST/PUT/DELETE /split-people` | people and payment details |

## Privacy and security
- Friends' numbers and payment details are never sent to OpenAI and never logged. The photos are.
- A message reaches WhatsApp only through the link the owner taps.
- Names and items are stripped of line breaks and control characters before they enter a message.

## Compatibility and rollback
`V63` only adds tables. The previous version ignores them, so the code can be rolled back without the database.

## Risks
- **Misread amounts.** The total check catches most, and the owner confirms the rest. Two errors that cancel out can pass.
- **Blurry or handwritten bills** may need typing.
- **Quality on real bills is unknown** until tested. Evaluation uses made-up bills, and the owner tries real ones after release.
- **Long group messages** may be cut by a browser or phone. Copying is the fallback.

## Open questions
None.
