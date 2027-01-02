# Design

## When it is quiet and when it asks

| Payment | What happens |
| --- | --- |
| A shop the owner already classified | Recorded quietly |
| A named shop, and the model is sure of the category | Recorded quietly |
| A repeated payment whose earlier answers agree | Recorded quietly, as today |
| No shop name and no agreeing answers | Neutral name, asks |
| A named shop, but the category is unsure | Keeps the shop's name, asks for the category |
| One side of a possible transfer | Stays in Tinjau under transfers, as today |

## Decisions

1. **Code, not the model, decides the name of a payment without a shop.** It is the neutral name that habits already use, and the merchant stays empty. Rejected: asking the model not to guess, because its guess is useful as a button and instructions are not a guarantee.
2. **The guessed category and pillar stay until the answer.** Reports would otherwise show more "Tanpa kategori", and the entry is already marked as unanswered. Only a wrong name looks like a fact.
3. **The guess becomes a button.** It keeps its place among the suggestions, so a right guess still costs one tap.
4. **A flag always comes with a question.** The reasons `low_confidence`, `model_flagged`, `model_fallback` and `uncertain_category` open one for named shops too: "Kedai Awan, termasuk apa?". Tinjau already lists these payments, so the owner gets no extra work, only the same work in both places. Transfer doubts keep their own flow.
5. **An answer for a named shop keeps the shop's name** unless the owner types another one, and teaches that shop through the existing memory.
6. **No new switch.** Habits, shop memory and the confidence limit keep their settings.

7. **A named shop is asked for its category only.** The prompt is "Kedai Awan, termasuk apa?", the buttons are categories, and the guess comes first. Typing a category's name also keeps the shop's name.
8. **A possible transfer is never asked twice.** With `ambiguous_movement` among the reasons, a named payment stays in Tinjau's transfer list.

## Failure behaviour
If the question cannot be created, the payment stays recorded and flagged in Tinjau, as today.

## Rollback
Revert the merge. Questions already open can still be answered.

## Risks
- Neutral names look plainer until they are answered. That is intended: the payment is not known yet.
- A name in wording the parser does not read yet is treated as a guess. It is the first button, so it costs one tap.
