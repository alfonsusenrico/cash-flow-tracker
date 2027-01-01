# Tasks

## 1. Search
- [x] 1.1 Match account and parent names and list a searched move once. Evidence: `backend/tests/test_ledger_search.py`, including another owner's account and the call without `logical_movements`.

Expected Result: an account's name finds its transactions, each move once.

## 2. Transaksi
- [x] 2.1 Order, name, strip and wrapping of the types. Evidence: `ledger/page.test.tsx` and measurements at 390 and 1024 px.
- [x] 2.2 "Jenis transaksi" in the filter and "Lihat semua waktu" on an empty result. Evidence: `ledger/page.test.tsx`.

Expected Result: credit transactions are found from the page itself.

## 3. Elsewhere
- [x] 3.1 Palette without duplicates, with credit entries. Evidence: `CommandPalette.test.tsx`.
- [x] 3.2 Link from the account window. Evidence: `accounts/page.test.tsx`.

Expected Result: credit transactions are found from ⌘K and from the account.

## 4. Verification and delivery
- [x] 4.1 Run the backend and web checks and the browser check. Evidence: `verification.md`.
- [ ] 4.2 After the owner accepts: archive, push and open the merge request.
