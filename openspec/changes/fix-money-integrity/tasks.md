# Tasks: Fix Money Integrity

## Phase 1: Schema
- [ ] 1.1 Add `V61`: trade facts table, `transactions.request_fingerprint`, removal of invalid reimbursement links with recomputed allocations.
  - Evidence: Flyway applies `V1`–`V61` to an empty PostgreSQL 16; `test_money_integrity_migration.py` runs the migration on invalid links and compares the result with the service.
- Expected Result: the schema can store what a trade changed, and no stored link lowers spending wrongly.

## Phase 2: Trades and Valuation
- [ ] 2.1 Record trade facts from the web trade and the broker notification, and reverse them on deletion.
  - Evidence: `test_investment_trade_reversal.py` covers latest and earlier purchase, sale, broker trade, sold units, missing facts, another owner, and concurrent deletion.
- [ ] 2.2 Refuse editing a trade as a generic movement and hold broker oversells for review.
  - Evidence: negative tests in the same file assert unchanged legs, units and balances.
- [ ] 2.3 Value every holding by one rule and refuse value updates that need units.
  - Evidence: `test_holding_valuation.py` covers each row of the design table, net worth, goals and conversion.
- Expected Result: units, value and ledger agree after every trade action.

## Phase 3: Reconciliation
- [ ] 3.1 Refuse valued accounts in both routes and parents with active pockets in the single route; return `balance_source`.
  - Evidence: `test_valued_account_reconciliation.py`, including full rollback of a mixed batch.
- [ ] 3.2 Leave valued accounts out of the batch dialog, tile and detail actions.
  - Evidence: component tests for the dialog, tile and detail.
- Expected Result: only ledger balances can be adjusted.

## Phase 4: Reimbursement Links
- [ ] 4.1 Drop invalid links in bulk recategorise, Tinjau recategorise, suggestion accept, purpose answer and top-up conversion, and restore them on undo.
  - Evidence: `test_reimbursement_link_recategorise.py` covers each path, its undo, and an expense deleted meanwhile.
- Expected Result: a reimbursement is either income or a reduction, never both.

## Phase 5: Retries
- [ ] 5.1 Return the original transaction, trade or movement for a repeated request and refuse a differing one.
  - Evidence: `test_submission_retries.py` covers lost responses, concurrency, 59 to 64 character keys, differing requests and rows without a fingerprint.
- [ ] 5.2 Send one identifier per submission intent from the manual form, debt payment, trade and top-up.
  - Evidence: helper unit tests and one retry test per form.
- Expected Result: saving again after a lost response records the money once.

## Phase 6: Verification
- [ ] 6.1 Run the checks CI runs and record them in `verification.md`.
  - Evidence: full backend suite, frontend type check, lint, tests and build, `openspec validate --all --strict`, `git diff --check`.
- Expected Result: a clean, committed branch ready for the owner's review; the change stays active until accepted.
