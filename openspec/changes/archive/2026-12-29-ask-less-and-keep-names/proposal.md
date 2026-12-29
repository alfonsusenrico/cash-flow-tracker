# Proposal

> Approved by owner: 2026-12-29

## Why
Two things annoy the owner most about automatic recording: wrong names, and being asked again about payments already answered the same way.

- Since 1 November the owner changed the name on 84 of 88 answered AI rows. The model also reworded 42 of 77 answers the owner had typed.
- 29 of 89 answers were for the same account and wording that already had three answers. Only one of them met the current rule, because it also needs three earlier amounts within ±25%.

## Expected Outcome
- After three matching answers the app stops asking for that kind of payment, whatever the amount, unless it is more than twice the largest amount answered so far.
- A typed answer is saved word for word.
- A payment recorded without asking never borrows a name from another payment unless the owner always uses that name.
- When the app does ask, the owner's likely past names are one tap away.

## What Changes
- The habit rule uses labels near the amount first, then labels of any amount up to twice the largest confirmed one.
- The AI still chooses category and pillar for typed answers, but no longer writes the name, and it may add a shop only when the owner typed it.
- A neutral name such as "QRIS BCA" replaces guesses, and past names are offered once each.
- Pengaturan > Kebiasaan shows the name and the amount limit of each habit.

## Non-goals
- The nightly AI review of the owner's corrections (step 2). It needs its own change. The owner approved sending edits to OpenAI for it, personal names included.
- Editing or deleting learned habits.
- Typed captures ("Tulis transaksi"), payments that name a shop, and income.

## Capabilities
### Modified Capabilities
- `habit-learning`: amount rule, settled names, list entries.
- `notification-purpose-questions`: suggestions, typed answers.

## Impact
- Backend: `habits.py`, `habit_list.py`, `purpose_questions.py`, `purpose_normalization.py`, `notification_application.py`. Web: `HabitsSettings`.
- `GET /api/habits` entries gain `name` and `amount_limit`. No migration, no new prompt, no model change, no companion update.
- Rollback: redeploy the previous release, or set `HABIT_AUTO_RECORD_ENABLED=false` to be asked again.
