# Design

## When it is silent, asks, or does nothing

| Situation | What happens |
| --- | --- |
| Earlier choices agree strongly and the source holds enough | Completed silently, with its basis shown |
| Earlier choices disagree, or the source holds too little | Asks, with the likely source first |
| The other side normally reports itself | Waits for that report, as today |
| No earlier choice for this kind of arrival | Today's behaviour; completing it once starts the learning |

## Decisions

1. **The key is bank, receiving account and text signature.** The signature already separates a cash deposit from a transfer and a top-up, in both of the bank's apps. Rejected: a list of phrases such as "Setoran Tunai", which breaks when the bank rewords them.
2. **Evidence is the latest 10 completed moves with that key.** The choice is the account the other side is on now. A source changed after automatic completion is a correction and weighs 2, as for payment pockets. Nothing is backfilled, because the moves already hold the answers.
3. **A side that had its own notification counts as "reported by its own app".** If that is the leading choice, the arrival waits. Without this, a bank top-up would be completed or asked about seconds before its own report arrives.
4. **The existing rule decides:** (agreeing weight + 1) ÷ (total weight + 2) of at least 0.75 completes, anything less asks. Two agreeing choices are enough, and five of six still complete, so one exception does not end a habit. Rejected: always completing cash deposits, because someone else can deposit cash into the account.
5. **The source must hold the amount at that time.** Otherwise it asks. A cash balance below the deposit means something else is missing, and completing it would push the balance under zero.
6. **Completion uses the function Tinjau uses.** An existing matching row is linked instead of doubled, several matches leave the arrival in Tinjau, and a late report of the other side confirms the move.
7. **The question is a purpose question whose buttons carry an account.** Companions from 1.8.0 show any suggestion with an id and a label on a recorded income, so no release is needed. Free text is off, because a typed account name could be read as a category. Accounts outside the four are chosen in Tinjau. Rejected: the source-pocket question, which installed phones accept only for the bank it was built for and only before recording.
8. **"Bukan dari akun saya" opens the ordinary question** "Apa ini?" on a cash deposit. An arrival that names the owner stays in Tinjau. It also counts as a choice, so a mixed history keeps asking.
9. **The server checks the choice again at answer time:** the account is active, the owner's, liquid and without pockets. Undo within 10 minutes removes the added side and opens the question again.
10. **The existing switch for learned pockets also turns this off,** which means asking instead of completing.

## Data and API
The event stores the basis beside its interpretation. Suggestions get the kind `source_account` with an `account_id`; the other fields keep their meaning. `GET /api/habits` gains `arrivals`.

## Failure behaviour
If learning fails, the arrival is recorded as today and the error is logged without amounts or names. A refused completion leaves the arrival in Tinjau.

## Rollback
Turn the switch off or revert the merge. Completed moves are ordinary moves and stay valid.

## Risks
A wrong automatic source moves a balance between two of the owner's own accounts, never the total. The basis text on the move and the balance check make it visible, and correcting it once makes the next one ask.
