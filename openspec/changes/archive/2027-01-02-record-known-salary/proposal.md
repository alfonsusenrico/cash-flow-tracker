# Record a known salary without asking

Approved by the owner on 2027-01-02.

## Why
The bank labels the salary as salary, it arrives once a month, and the owner has confirmed its source and every receipt. The app still asks "Apa ini?" each month. A holiday allowance or bonus arrives with the same wording, so the wording alone is not enough to stop asking.

## Expected Outcome
The monthly salary is recorded by itself, the alert says so, and the new cycle starts. Money with the same wording that does not look like the monthly salary is still asked about, and the question says why.

## What Changes
- An arrival that matches the confirmed salary in source, account, amount and timing is recorded in the salary category without a question.
- Any other arrival with that wording is asked about, with the difference in the question: "Jumlahnya beda dari gaji biasanya" or "Gaji periode ini sudah tercatat".
- The phone installed today shows it as recorded automatically, and "Perbaiki label" corrects it.

## Non-goals
Detecting a first or new employer, splitting salary into allowances, other repeating income, and changes to how cycles are calculated.

## Capabilities
Modified: `salary-cycles`, `notification-purpose-questions`. No project capability is added.

## Impact
No migration. Files: notification application, salary receipts, purpose prompts, the result's explanation, and messages in both languages. Merging to `main` deploys to production.
