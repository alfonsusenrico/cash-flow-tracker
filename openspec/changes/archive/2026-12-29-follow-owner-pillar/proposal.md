# Proposal: Follow the Owner's Pillar on Typed Entries

> Approved by owner: 2026-12-29, including the one-time update from past corrections. Result accepted by owner: 2026-12-29.

## Why
A review of the owner's corrections, approved on 2026-12-29, found that the Kakeibo pillar is what they correct most on typed entries. The owner confirmed they change pillars one entry at a time.

Reproduced on a migrated database with made-up entries:

1. **Correcting a typed entry never reaches its phrase.** A correction finds what to teach through the entry's bank notification. A typed entry has none, so the phrase's memory keeps the old pillar.
2. **The model's pillar can be kept as the owner's.** When the text names a shop, or the owner answered which account paid, the phrase is remembered as the owner's own decision. The next identical entry then repeats the pillar the owner had already corrected, without asking the model.
3. **Nothing carries over between similar phrases.** The paying account is learned per item ("parkir" for every parking place). The pillar is not.

## Expected Outcome
After the owner corrects a typed entry, the same phrase is recorded with the corrected pillar, category and name the next time. When the owner's corrections for an item agree, a new phrase for that item gets their pillar too. Corrections already made to typed entries count from the first day.

## What Changes
- A correction of a typed expense or income also updates the memory of its phrase, from every place an entry can be corrected, and undoing a review action restores it.
- When the model classifies a typed expense, its pillar gives way to the pillar the owner's entries for that item and category agree on, provided at least one of those entries is the owner's own decision.
- One migration teaches phrases the corrections already made.

## Non-goals
- No past transaction changes. The migration writes memory only.
- No learning of categories or names per item.
- No pillar learned for a whole category. The owner picks different pillars within one category, and the category's own default already covers the rest.
- No change to bank notifications: correcting a payment that names a shop already teaches that shop, and payments without a shop follow habits.
- No prompt, model or provider change, no extra model call, no new screen, no companion change.
- The nightly review stays stopped.

## Capabilities

### New Capabilities
None.

### Modified Capabilities
- `text-capture`: corrections teach the phrase, and pillars are learned by item.

The project's `Capabilities:` in `AGENTS.md` do not change.

## Impact
- **Backend:** `merchant_memory.py`, `review_undo.py`, `item_learning.py`, `capture_resolution.py`.
- **Database:** migration `V62`, data only, on `merchant_memory`.
- **API, frontend, companion:** none.
- **Delivery:** built and tested locally. Merge and production release remain the owner's.
