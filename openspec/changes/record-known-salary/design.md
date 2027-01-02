# Design

## When it is silent, asks, or does nothing

| Situation | What happens |
| --- | --- |
| Same source and account, amount within 10% of the last confirmed salary, at least 20 days after it | Recorded silently |
| Same wording, another amount | Asks, and says the amount differs |
| Same wording within 20 days of the last salary | Asks, and says this period's salary is already recorded |
| No confirmed salary source, or fewer than two confirmed receipts | Asks as today |

## Decisions

1. **All conditions must hold.** The arrival names no merchant, its bank wording is an explicit salary marker, and its bank, account and text signature equal those of at least two confirmed receipts. Rejected: the wording alone, which would record a holiday allowance as salary and start a false cycle.
2. **The amount may differ by up to 10% from the latest confirmed receipt.** Small deductions and a normal yearly raise pass. A larger raise asks once, and the answer becomes the new reference. Rejected: an exact amount, which asks after every small deduction.
3. **At least 20 days must have passed since the latest confirmed receipt.** An allowance equal to one month's salary usually falls inside that time and is asked about. Rejected: the payday setting, because real paydays move around weekends and holidays.
4. **It is its own rule, not a habit.** Habits never record income, and that stays true. It follows the same switch, `HABIT_AUTO_RECORD_ENABLED`.
5. **The name and category are those of the latest confirmed receipt.** The existing detection then confirms the receipt and starts the cycle. Nothing else marks a receipt.
6. **The result uses the explanation field that companions already show** for automatic records: "Dicatat otomatis: Gaji", with "sama seperti 3 gaji sebelumnya".
7. **The question stays the ordinary purpose question.** Only its prompt gains the reason, and its first suggestions come from the owner's earlier answers, which include earlier allowances.

## Failure behaviour
If salary data cannot be read, the arrival is recorded and asked about as today. Undoing or changing the label removes the receipt through the existing rules and recalculates the cycle.

## Rollback
Turn the switch off or revert the merge. Recorded rows stay valid.

## Risks
If an allowance of the same amount arrives more than 20 days after a salary and before the next one, it is recorded as salary and the real one is asked about a few days later. That question names the earlier row, so both can be corrected.
