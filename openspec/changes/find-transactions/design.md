# Design

1. **Credit follows "Masuk" in the one list of types.** The strip, the rail and the filter read the same order. At 390 px the first four names fit, and at 360 px the fourth is cut near its end, which also says there is more. Rejected: a dropdown on the phone, which costs a second tap for the common types, and three rows of chips, which push the list down by about 90 px.
2. **The phone strip shows no counts.** They stay available to screen readers. Keeping only the chosen type's count was tried first and left "Kredit /" on screen at 390 px.
3. **The strip scrolls itself** to the chosen type by setting its own scroll position. `scrollIntoView` could also move the page.
4. **The search asks each row about its account** through `account_id IN (matching accounts)`, which the database evaluates once per query. The pattern is the same for the account and its parent, so "Jago" finds its pockets.
5. **A searched move is one row.** The receiving side is dropped only when the sending side matches the same text. If only the receiving side matches, as with "GoPay" for a move from BCA, that side is the row. Rejected: always showing the sending side, which would list a row whose own text does not match.
6. **Palette words match in any order**, so "kredit paylater" finds "Kredit / Paylater". `/accounts` returns pockets both on their own and inside their account, and repeated keys left old rows on screen. Each account is now listed once, with its parent's name.

## Failure behaviour
A failed search keeps today's error state. An unknown `type` in the URL still means "Semua".

## Risks
Searching a word that is also an account name, such as "Jago", returns more rows than before. The filter chips and the account filter narrow it.

## Rollback
Revert the merge. Nothing is stored differently.
