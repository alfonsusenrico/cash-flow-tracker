# Proposal: Fix Money Integrity

> Approved by owner: 2026-12-29

## Why
Five defects let a correct owner action leave a wrong figure behind:
1. **Deleting a trade keeps its units.** Deleting a buy or sell removes the two ledger legs and leaves the position's units and average price as they were, because no table records what a trade changed.
2. **A sold-out position is worth one unit.** With zero units the valuation falls through to the manual rule and reads the per-unit price as the whole value.
3. **Valued holdings are reconciled as cash.** The batch dialog and "Sesuaikan saldo" compare a displayed market value with the ledger balance and book the gap as an adjustment.
4. **A recategorised reimbursement counts twice.** Three recategorise paths keep its links, so it is income and still lowers the expense it repaid.
5. **A retried save records money twice.** Four web forms send no retry identifier, a repeated trade identifier answers 500, and movement identifiers of 59 to 64 characters are cut differently when read and written.

## Expected Outcome
- Deleting a trade returns cash, units and average price to what they would be without it, or is refused with a reason and changes nothing.
- A sold-out holding shows Rp 0 and no gain, in Rekening, net worth, Beranda and goals alike.
- Only accounts whose shown balance is their ledger balance can be adjusted to an actual balance.
- A reimbursement moved to an ordinary income category stops lowering spending, and undoing the move brings the link back.
- Saving again after a lost response shows success and records the money once.

## What Changes
- **Database (`V61`):** a trade-facts table keyed by movement, a request fingerprint on `transactions`, and removal of reimbursement links that are already invalid, with the remaining allocations recomputed.
- **Trades:** both writers (web trade, broker notification) record trade facts; deleting a movement reverses them under the account lock; editing a trade as a generic movement is refused; a broker sale above the owned units waits in Tinjau instead of being clamped to zero.
- **Valuation:** one rule decides a holding's value, its cost and whether the figure is a valuation; `GET /api/accounts` returns `balance_source`.
- **Reconciliation:** both server routes refuse valued accounts; the dialog, the tile and the detail stop offering the action; the single route also refuses a parent with active pockets.
- **Reimbursements:** bulk recategorise, Tinjau recategorise, accepted history suggestions, purpose answers and top-up conversion drop links that became invalid; review undo restores them.
- **Retries:** one shared web helper gives each submission intent one identifier; the server answers a repeat with the original result and refuses a reused identifier whose request differs.

## Non-goals
- No estimate of units for trades recorded before `V61`; they cannot be deleted, and the owner records the opposite trade.
- No repair of positions, valuations or adjustments that are already wrong in an existing database.
- No replay of later purchases to recompute an average when a sale is deleted.
- No change to the Android companion, Tinjau layout, backups, or any LLM prompt or provider.
- No production access. Verification is local, on disposable PostgreSQL 16 with synthetic data; release and the owner's production confirmation follow separately.

## Capabilities

### New Capabilities
*(None)*

### Modified Capabilities
- `investment-trade-recording`: trades are reversible; oversells from a broker notification wait for review.
- `clean-core-ledger`: value of sold-out and unit-less holdings.
- `investment-amount-conversion`: a holding without units converts at zero.
- `account-reconciliation`: valued accounts and parents with pockets are not reconciled as cash.
- `reimbursement-offsets`: every recategorise path follows the link rule; invalid stored links are removed.
- `review-undo`: undo restores the links its action removed.
- `idempotent-public-transactions`, `internal-movement-api`: repeats, differing requests and long identifiers.

The `money`, `database`, `api-consumers` and `multi-user` standards already listed in `AGENTS.md` apply; no capability is added.

## Impact
- **Backend:** `ledger_mutations.py`, new `investment_trades.py`, `holding_valuation.py` and `submission_identity.py`, `notification_application.py`, `batch_reconcile.py`, `reimbursement_links.py`, `review_undo.py`, `transaction_bulk.py`, `history_suggestions.py`, `purpose_questions.py`, `investment_topups.py`; routers `transactions`, `movements`, `accounts`, `review`.
- **Frontend:** `ManualView`, `DebtPaymentDialog`, `InvestmentTradeModal`, `InvestmentTopupModal`, `BatchReconcileDialog`, `Tile`, `AccountDetailDialog`, a shared submission helper and both catalogues.
- **API compatibility:** `balance_source` is additive. **BREAKING** for a client that reuses an `idempotency_key` with a different request: it now gets 409 `idempotency_mismatch` instead of 200 for the earlier record.
- **Dependencies:** none.
