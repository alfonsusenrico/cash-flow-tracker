# Design

## Context
Habit evidence, weights, the 90% threshold and the live-label rules stay as they are. Everything is recomputed from the owner's stored labels, so the new rule applies to past answers at once and an undone answer stops counting.

## Decisions

### D1: Near amounts first, then any amount
Labels within ±25% decide when they settle the payment. Otherwise the key's latest ten labels of any amount decide, with two guards: a near label that contradicts them keeps the question, and the payment may be at most twice the largest confirmed amount.
- Rejected: any amount only. It would ask about a key with two purposes at two amounts, which is recorded today.
- Rejected: a wider band. In the simulation ±50% made slightly more mistakes and asked no less.

### D2: The owner's words are the name
The name of a typed answer is the typed text. The model's category and pillar are still used, because they are choices from the owner's own list and are validated. A merchant is kept only when the text contains it.
- The prompt and its schema stay unchanged, so its evaluation baseline still holds. The returned description is ignored, and a placeholder description no longer discards a good category.

### D3: A name is reused only when it is settled
The name and merchant follow the category's 90% rule among the agreeing labels. Otherwise the row gets a neutral name from the notification: the channel and bank ("QRIS BCA"), or the bank's category ("Pengeluaran Groceries").
- Rejected: the name of the nearest time of day (used before). It repeats one payment's name on another.

### D4: Past names are choices, once each
Suggestions are grouped by name, so one name filed two ways uses one place. With five places, the guess, the current classification and three past names fit.

### D5: The list shows the rule in use
A key whose labels agree is one entry with its limit. A key with mixed labels keeps one entry per amount band.

## Why no AI in this step
Three equal answers are a count, and a count is exact, free, instant and explainable. In a replay of the owner's history this rule was right in all 11 cases within twice the amount. The naming problem came from the model rewriting text the owner had already typed. AI fits step 2, where it looks for patterns that counting cannot see.

## Risks
- A different purpose behind the same wording is recorded wrongly until the owner corrects it. A correction weighs double and the next payment is asked again. In the simulation with one purpose at many amounts, those payments were asked 30% of the time instead of 73%, and wrong records rose from 2.2% to 2.6% of all payments.
- Neutral names are less specific. They are true, and the category is already right.
