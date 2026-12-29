# Tasks: Follow the Owner's Pillar on Typed Entries

## 1. Corrections reach the phrase
- [x] 1.1 Return the typed phrase's key in `transaction_event_key` (D1). Evidence: tests that fail on `cab92b9f` and pass after, for a named shop, an answered account and a plain item.
- [x] 1.2 Cover bulk pillar edits, category edits, transfers linked later, a row with both a notification and a capture, and two owners. Evidence: database tests.
- [x] 1.3 Restore the phrase's memory on review undo (D5). Evidence: undo test comparing the memory row before and after.

**Expected Result:** a typed phrase needs one correction.

## 2. Pillar per item
- [x] 2.1 Add the item pillar decision to `item_learning.py` (D3). Evidence: tests for agreement, one exception, no owner decision, another category, a category-wide change, undone and deleted rows, and the 10-entry limit.
- [x] 2.2 Use it for model classifications and in the category question's options. Evidence: capture tests with a mocked provider, including the model's pillar kept without evidence and an income left without a pillar.

**Expected Result:** agreeing corrections of an item apply to its new phrases.

## 3. Past corrections
- [x] 3.1 Write `V62` (D4). Evidence: on PostgreSQL migrated to `V61` with synthetic rows, the right phrases change, transactions stay identical, and a second run changes nothing.

**Expected Result:** corrections made before the upgrade count.

## 4. Verification and delivery
- [x] 4.1 Run the backend suite as CI does, in parallel parts, and `openspec validate --all --strict`. Evidence: counts in `verification.md`.
- [x] 4.2 Type, correct and retype an entry in the local app. Evidence: result in `verification.md`.
- [x] 4.3 Review the diff and present the result to the owner.
- [x] 4.4 After acceptance: sync and archive, push the branch, open the pull request when the owner says so, and report its URL.

**Expected Result:** one reviewed branch, ready for the owner to merge.
