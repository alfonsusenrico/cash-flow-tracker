# Tasks

## 1. Analisis holds the report
- [x] 1.1 Shared frame with four tabs, menu entry and links removed, counts moved. Evidence: `analysis/layout.test.tsx`, `workspace.test.tsx`, browser check of old links.

Expected Result: the report is one tab away from the overview and old links still open it.

## 2. Shorter menus
- [x] 2.1 "Lainnya" with six rows, one palette name, and no doubled entries on Transaksi. Evidence: `workspace.test.tsx`, `ledger/page.test.tsx`.
- [x] 2.2 Settings groups and Kategori. Evidence: `settings/layout.test.tsx`, `CategoriesSection.test.tsx`.
- [x] 2.3 "Perlu dipilih" opens one place. Evidence: `page.test.tsx`, `insights/page.test.tsx`.

Expected Result: each thing has one obvious place.

## 3. Verification and delivery
- [x] 3.1 Web checks and the browser check at 390, 1024 and 1440 px. Evidence: `verification.md`.
- [x] 3.2 After the owner accepts: merge the spec text of `find-transactions` into the ledger requirement, archive, push and open the merge request.
