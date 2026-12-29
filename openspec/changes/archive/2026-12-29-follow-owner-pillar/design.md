# Design: Follow the Owner's Pillar on Typed Entries

## Context
`record_owner_corrections` calls `transaction_event_key`, which reads only `notification_events`. For a typed entry it returns no key, so `learn_from_owner` writes at most the entry of the shop's name, never the phrase key `text_captures.match_key`. `learn` stores a phrase as `owner` when the owner answered any question or named the shop, whoever chose the pillar. `owner_memory_hit` then records the next identical phrase without the model.

The existing requirement "Merchant Memory Learned From the Owner" already asks each correction to update its key's entry. This is a defect against it, plus one small addition (D3).

## Goals and non-goals
Goals: a correction is made once per phrase, and agreeing corrections carry over within an item. Non-goals are in the proposal.

## Decisions

### D1. The entry's key includes the typed phrase
`transaction_event_key` returns the `match_key` of the recorded capture when the row has no notification. The correction's feedback row stores that key too. All callers gain it at once: edits, bulk edits, category and pillar completion, review answers, and the removal of automatic memory when a row becomes a transfer.

A row with both a notification and a capture keeps the notification's key, as now.

*Rejected:* fixing only the transaction edit endpoint. Bulk and review edits would stay broken.

### D2. The latest correction of a phrase wins
As with shops today, one correction sets the phrase's memory at once. A phrase that is sometimes one pillar and sometimes another follows the last correction.

*Rejected:* waiting for several agreeing corrections. The owner would keep correcting a phrase they already corrected.

*Rejected:* storing a phrase as `ai` when the model chose the pillar. The app would ask or call the model more often for phrases that are right. With D1 one correction is enough.

### D3. Pillar per item and category
It applies only when the model classifies a typed expense, after the owner's answer and the phrase's own memory. The model still chooses the category.

- **Evidence:** the latest 10 recorded captures of the item group whose row is still a plain expense in the chosen category. Undone, deleted and linked rows are out.
- **Pillar:** the row's effective pillar now.
- **Owner's decision:** the row's own pillar differs from the one in the capture's `recorded_rows`, or the owner answered the category question. It weighs 2, others weigh 1. Changing the pillar of a whole category is not a decision about its rows.
- **Decision:** the rule of `pocket_learning.decide`: applied when (agreeing + 1) / (total + 2) is at least 0.75 and at least one agreeing row is the owner's decision.

The last condition keeps the model from confirming itself. Rows left alone still count against a change, so one exception among many does not flip an item.

The order of pillars becomes: owner's answer, phrase memory, item, model, category default. The category question shows the item's pillar beside a category in the same way.

*Rejected:* only telling the model more. It already sees corrected rows as similar history and the outcome cannot be guaranteed or tested.

*Rejected:* the same rule per category for shops and typed entries. It is broad, and the evidence is that pillars differ within a category.

### D4. Past corrections are taught once (`V62`)
For each owner and phrase, the migration takes the captured row with the latest live correction and writes its current name, shop, category, pillar and offset to the phrase's memory as `owner`. It skips transfers, movement categories, deleted rows and undone captures, and phrases whose category the owner has answered since. Running it again changes nothing. It logs no names or amounts.

D3 needs no migration, because it reads the ledger.

**Rollback:** the previous application version reads the same table, so it can be redeployed without undoing `V62`. The replaced memory values are not kept.

### D5. Undo stays exact
`learned_memory_keys` also returns the phrase key of a typed row, so undoing a review action restores that memory. Undoing a capture keeps its current check: it refuses once the row was edited.

## Failure behaviour
The lookups run in the same database transaction as the edit or recording. A failure rolls both back. With the model off or failing, the category question is asked as now.

## Privacy and security
Every query is limited to the owner's `user_id`. Nothing new is sent to the model or logged.

## Risks
- **A one-off choice sticks to a phrase** (D2). The next correction reverses it.
- **An item group that mixes different things**, such as "makan", may not agree. Then the model decides, as today.
- **Little evidence at first.** The item rule helps only from the first correction of an item, and the count of corrections is small. The effect is measured by counting pillar corrections later, which needs the owner's approval for production.

## Open questions
None.
