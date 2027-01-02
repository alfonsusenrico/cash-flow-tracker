# Design

1. **The new type has its own validator.** A question on a move is accepted only with type `set_aside_purchase`, a move result, a positive remaining amount not above the move's, and the existing limits for labels and text. The rules of purpose questions stay as they are. Rejected: loosening the purpose validator, which would let a wrong question through for ordinary rows.
2. **Tanya shows one card.** It has the amount and credit account, up to three suggestions, the text field and "Bukan belanja", with the same controls and states as a purpose question.
3. **Replies reuse the stored outbox,** keyed by question and reply id, so an offline answer is sent once. After a partial answer the phone shows the question the server returns for the rest.
4. **It is a light question.** It follows the evening reminder setting and posts nothing on its own.
5. **Older servers send no such question,** and a newer phone then behaves as 2.4.10 does.

## Failure behaviour
A question closed on the web settles the row at the next check. An invalid question keeps the move visible and stores a reason code without its text.

## Rollback
Installing an older version is not supported by Android. The server setting stops the questions instead.
