# Find transactions

Approved by the owner on 2027-01-01 as step 2 of the web improvement plan. Accepted by the owner on 2027-01-01.

## Why
The owner looked for the transactions paid with credit (paylater) and found no menu or filter for them. The type exists, but at 390 px "Kredit" starts at 692 px of a strip that ends at 374 px, nothing shows that the strip scrolls, and "Filter" has no type field. Searching an account name such as "GoPay" finds only rows that mention it, and lists most moves twice. The ⌘K palette lists every pocket twice and keeps old results while typing.

## Expected Outcome
"Kredit / Paylater" is visible on the phone without scrolling, selectable in "Filter" and reachable by typing "kredit" or "paylater" in ⌘K. Searching an account name lists that account's transactions, each move once. An empty result offers the whole history.

## What Changes
- "Kredit" reads "Kredit / Paylater" and comes after "Masuk". The phone strip leaves out the counts and scrolls to the chosen type. From 768 to 1199 px the types wrap instead of being cut off.
- "Filter transaksi" gets "Jenis transaksi", and "Atur ulang" clears it too.
- The search also matches the account and its parent, and lists a move once.
- An empty result within a period offers "Lihat semua waktu".
- The account window links its recent transactions to Transaksi.
- The palette lists each pocket once, matches words in any order, finds credit accounts by "kredit" or "paylater", and opens the credit transactions.

## Non-goals
Searching amounts or dates, saved filters, and any change to totals, categories or stored data. No production access.

## Capabilities
Modified: `transaction-ledger-management`, `mobile-native-layout`, `executive-sidebar-layout`, `accounts-wallet-view`. No project capability is added.

## Impact
`GET /api/transactions` matches more rows for `q`, and with `logical_movements=true` a search lists a move once. Without that flag both sides stay listed. No migration. Files: `backend/app/routers/transactions.py`, the ledger page, `LedgerFilterDialog`, `CommandPalette`, `AccountDetailDialog`, messages and styles.
