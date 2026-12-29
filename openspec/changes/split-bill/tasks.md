# Tasks: Split a Bill From a Photo and Send It on WhatsApp

## 1. Shares and data
- [ ] 1.1 Compute shares as pure functions (D5). Evidence: tests for every scenario, plus generated bills whose shares always equal the total and are never negative.
- [ ] 1.2 Add `V63` (D2). Evidence: Flyway from `V1`, and tests that the database refuses another account's person, payer or transaction.
- [ ] 1.3 Add the people, payment details and bill routes. Evidence: API tests for saving, versions, archiving, copied details and ownership.

**Expected Result:** a typed bill can be split exactly.

## 2. Photos and reading
- [ ] 2.1 Store, serve and delete photos (D3, D8). Evidence: tests for type, count, rotation, removed metadata, ownership and the 30-day clean-up.
- [ ] 2.2 Add image input to the provider, the prompt, and the read route. Evidence: tests with a mocked provider for success, bad output, timeout, daily limit, two reads at once, and logs without content.
- [ ] 2.3 Evaluate with made-up bill images: tax added and included, service, discounts, two photos, long bill, faded print, hidden instruction. Evidence: a run with the real model, recorded in `verification.md`. The bar: every readable case has the right items and total, and no case follows the hidden instruction.

**Expected Result:** a clear photo becomes a bill the owner only has to check.

## 3. The page
- [ ] 3.1 Add the navigation entry, the list and the four steps with their empty, loading and error states. Evidence: component tests.
- [ ] 3.2 Add people and payment details. Evidence: component tests.
- [ ] 3.3 Check both languages, both themes, 390 px and 1440 px, keyboard and focus. Evidence: browser run with an accessibility check.

**Expected Result:** a bill goes from photo to shares on a phone or desktop.

## 4. Sending
- [ ] 4.1 Build the messages and links (D6). Evidence: tests for both ways, both languages, a friend as payer, special characters, a missing number and a very long bill.
- [ ] 4.2 Add the sending step. Evidence: component tests, and a browser run that checks the opened address without contacting WhatsApp.

**Expected Result:** both ways open WhatsApp with the right message.

## 5. Tracking
- [ ] 5.1 Suggest repayments, accept, mark by hand and undo (D7). Evidence: database tests for every scenario and unchanged ledger rows where nothing was accepted.
- [ ] 5.2 Show progress and suggestions on the page. Evidence: component tests.

**Expected Result:** the owner sees who still owes them.

## 6. Verification and delivery
- [ ] 6.1 Run the backend and frontend checks as CI does, and `openspec validate --all --strict`. Evidence: counts in `verification.md`.
- [ ] 6.2 Update `AGENTS.md` references. Review the diff and show the owner the working page.
- [ ] 6.3 After acceptance: sync and archive, push the branch, open the pull request when the owner says so, and report its URL.

**Expected Result:** one reviewed branch, ready for the owner to merge.
