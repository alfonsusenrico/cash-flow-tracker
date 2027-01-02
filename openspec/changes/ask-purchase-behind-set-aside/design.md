# Design

## Context
A captured move into a pocket is recorded as two linked rows, and its event is finished. Purpose questions exist only for single rows. Catat already turns a few words into a name, category, pillar and date, and learns from corrections.

## When it is silent, asks, or does nothing

| Situation | What happens |
| --- | --- |
| No set-aside pocket is chosen | Nothing, as today |
| Unmatched typed purchases explain the exact amount | Matched silently, no question |
| One typed purchase differs by at most Rp1.000 | Asks, with that purchase as the first button |
| No purchase explains it | Asks "Belanja apa?" |
| Money leaves the pocket, or the move was typed by hand | Nothing |

## Decisions

1. **The owner chooses the pocket in the credit account's form.** `accounts.set_aside_account_id` is allowed only on a credit account. It must be the owner's active liquid account without pockets, and one pocket serves one credit account. Rejected: recognising the pocket by its name, which breaks on a rename, and learning it, which would ask about ordinary savings first.
2. **The app never records the purchase by itself.** The move proves an amount, not what was bought. Rejected: recording "Belanja paylater" and letting the owner fix it, because wrong names are what the owner dislikes most.
3. **Matching comes before asking.** Candidates are unmatched purchases on the credit account from 7 days before to 2 days after the move. One purchase, or a single combination of two or three, must equal the amount exactly. Two possible matches ask instead, and one purchase of the exact amount wins over combinations. A match only links; it changes no row.
4. **A question has a remaining amount.** It starts at the move's amount less matched purchases. An answer without an amount uses all of it. A smaller amount in the answer records that purchase and keeps the question open for the rest. A larger one is refused with a message. Transfers are often rounded, so up to Rp1.000 more is accepted and up to Rp1.000 left over closes the question. Rejected: reading several purchases from one sentence, which Catat does not do today.
5. **Answers use Catat's reader with the amount ceiling and the account fixed.** The account always comes from the setting. Code owns the amount and the time, which is the move's own unless the text names a day such as "kemarin". A clock time alone ("jam 9") is ignored. The model only reads the name, category and pillar, so learned items, pillars and corrections apply here and answers teach them, except which account usually pays: the credit account here is the setting's choice, not a habit. If the model is unavailable, the purchase is saved with the owner's words and waits in Tinjau for a category.
6. **Buttons come from earlier purchases on the same credit account,** ranked by the nearest amount, then how recent and how often. Each shows its name and category. A button's id comes from its content, so an offer that changed meanwhile is refused instead of recorded as something else. "Bukan belanja" is always last and closes the question for that move only.
7. **Typing the purchase closes the question.** Saving, editing or deleting a purchase on the credit account runs the same matching again in that transaction.
8. **The purchase is created by the function Catat uses,** paid in full, and a repeated answer returns its stored outcome and creates nothing. Undo within 10 minutes removes the purchase and opens the question again.
9. **It is a new question type, `set_aside_purchase`.** Installed phones reject a question on a move, so the result carries it only for companions that declare support, from 2.5.0. Older phones show the move as today and the web asks. Every list and count that filters on `purpose` includes the new type on purpose, not by accident.
10. **It waits quietly.** It is a light question: no interruption, one evening summary. When the move's own source pocket is unknown, that question comes first, because nothing is recorded without it.

## Data
`set_aside_moves` holds one row per move: credit account, question id, whether the owner said it is no purchase, and the stored replies. `set_aside_purchases` links a move to purchases with the amount each explains, and a purchase belongs to one move at most. Deleting a move or purchase removes its link and matches again. Past moves are not asked about.

Whether a question is open is worked out when it is read, never stored: the move still exists and still goes into the credit account's pocket, neither account is archived, it was not answered with "Bukan belanja", and more than Rp1.000 is unexplained. Rejected: a stored state, because every edit, deletion, archive and undo would have to keep it correct. The question id changes after each answer, undo and separation, so an old one is refused.

The question is shown on the move's outgoing row, which is the one the transaction list shows, so the number in Tinjau equals the list filtered on waiting rows.

## Failure behaviour
Archiving the pocket, its main account or the credit account closes the open question and clears the setting, so the pocket can be chosen again elsewhere. A failed question never undoes the recorded move. A stale or repeated answer returns the stored outcome.

## Rollback
`SET_ASIDE_QUESTIONS_ENABLED=false` stops new questions. The column and tables can stay when the code is reverted.

## Risks
Money returned to the pocket for another reason asks once and costs one tap. A wrong exact match hides a question; the purchase window shows its move, and "Bukan untuk belanja ini" separates them. After that the app no longer links this move by itself, but still offers the purchase as a button.
