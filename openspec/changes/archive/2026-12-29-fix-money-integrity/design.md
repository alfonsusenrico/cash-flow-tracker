# Design: Fix Money Integrity

## Context
A unit trade writes a movement (two linked legs) and changes `accounts.units` and `avg_buy_price`. Nothing links the two effects, so the movement can be deleted alone. The other four defects are rules that exist in one path and are missing in a sibling path.

## Goals and Non-Goals
- **Goals:** every deletion, retry, recategorisation and adjustment leaves ledger, units, valuation and spending consistent, or is refused and changes nothing.
- **Non-goals:** repairing figures that are already wrong, guessing units, replaying trades, changing notification prompts.

## Decisions

### D1. Trade facts in their own table, keyed by movement
- **Decision:** `V61` adds `investment_trades`: movement id (primary key), owner, position account, action, units, price, the position's units and average price before the trade, its average price after, and an identity column that gives trades an order. Both writers call one service that updates the position and inserts the facts in the same database transaction as the legs.
- **Why the extra columns:** units before and average after let a deletion prove that nothing else changed the position since, which "average before" alone cannot. The identity is assigned under the account lock, so it orders trades even when request times overlap.
- **Rejected:** parsing units from leg names (user text), units on `transactions` (only trades have them), and deriving units from amount divided by today's price (a guess).

### D2. Reversal rules
Deletion locks both accounts, re-reads the legs and the facts, then:
- **Buy:** subtract the units. The average returns exactly to its earlier value when no later purchase exists and the position still holds what this trade left (units and average match the facts, less later sales). Otherwise the trade's weighted contribution is removed: `(units × average − trade units × trade price) / remaining units`.
- **Sell:** add the units back and leave the average, which a sale never changes.
- **Refusals, 409, nothing written:** `trade_not_reversible` when units would become negative, when the remaining cost would be negative, or when the product is no longer tracked in units; `trade_facts_missing` when a leg sits on an investment position and no facts exist.
- "No later purchase" is used rather than "no later trade": a sale leaves the average alone, so the earlier average is still the exact answer, while the weighted formula after a sale can return a wrong or negative price.
- A movement into a product that records no units and is not amount-tracked has nothing to reverse and stays deletable.
- **Known limit:** deleting a sale that was followed by a purchase keeps the current average, as decided, although a full replay would give another figure.

### D3. No other path may change a trade
`PATCH /api/movements/{id}` checks only the accounts in the request, so a trade could be moved to two cash accounts. It now also checks the stored legs and facts and answers 422 `investment_trade_required`. Split already refuses investment legs; merge, completion, bulk edit and transaction edit or delete already refuse movement legs; review undo and capture undo reach only generic movements, and capture undo uses the same deletion.

### D4. Broker oversell waits for review
A sale above the owned units raises the new event code `broker_units_exceeded` before anything is written, so the event waits in Tinjau with its evidence. `insufficient_units` is not reused because its message needs two figures an event does not carry.

### D5. One valuation rule
`holding_valuation` returns the balance, its source (`ledger` or `valuation`), cost and gain for one account:

| Holding | Value | Source |
| --- | --- | --- |
| amount-tracked | stored value, else ledger | valuation |
| investment, units = 0 | 0, cost 0, gain 0 | valuation |
| units > 0 with a price | units × price | valuation |
| units > 0 without a price | ledger | ledger |
| no units, with a symbol | ledger, because the price is per unit | ledger |
| no units, no symbol, with a price | stored total | valuation |
| anything else | ledger | ledger |

Account list, creation response, net worth, cycle summary, pulse and goals all read this one figure. Conversion to amount tracking uses it too. `POST /api/accounts/{id}/valuation` divides by units; with zero units, or a symbol and no units, it would store a total as a per-unit price that is then ignored, so it answers 409 `valuation_units_required`, and the web hides "Perbarui nilai" there. Cost and gain are unknown for a symbol without units, because its ledger balance also contains later contributions.

### D6. Valued accounts are not cash
Both reconcile routes refuse an account whose source is `valuation` with 409 `valued_account_not_reconcilable`; amount-tracked products keep `amount_valuation_required`. `GET /api/accounts` returns `balance_source`, so the web does not copy the rule. No web flow reconciles a parent with active pockets (tile, detail and balance check all withhold it), so the single route takes the batch route's `account_has_pockets` refusal.

### D7. Links follow every classification writer
`drop_invalid_links` runs after the write in bulk recategorise, Tinjau recategorise, accepted suggestions, purpose answers and top-up conversion. The undo recorder notes the links of the captured rows before and after; undo inserts the removed pairs again only where both rows still qualify, then reallocates. A pair whose expense was deleted or became a movement leg meanwhile stays removed. `drop_invalid_links` itself forgot the other side of a removed link, so a second reimbursement on the same expense kept its smaller share; it now recomputes both sides.

### D8. Repairing stored links in SQL
`reallocate` is a greedy pass in a fixed order (reimbursement date and id, then expense date and id), and connected groups do not affect each other. `V61` deletes invalid links, sets the affected owners' links to zero and fills them in that same order, each taking the smaller of what the reimbursement has left and what the expense has room for. This is the same calculation, so SQL is safe here. A test compares it with the service on the same data.

### D9. Retry identity
- **Web:** `useSubmissionIntent` keeps an identifier and the time of the first attempt while the request is unchanged, and starts over when the request changes, a save succeeds, or a dialog is opened again. Forms that stamped "now" on each attempt use the kept time, so a retry is byte-for-byte the same request. The identifier reuses the existing reply-id helper, which also works on plain-HTTP local addresses where `crypto.randomUUID` does not exist.
- **Server:** the row that carries the key also stores a SHA-256 fingerprint of the request without the key and without default values, times in UTC. A repeat takes an advisory lock for owner and key, then returns the original result with `idempotent: true` when the fingerprints match and 409 `idempotency_mismatch` when they do not. Rows older than `V61` have no fingerprint and are compared by amount and type.
- **Leg keys:** one function builds `key:out` and `key:in` for lookup and insert.
- **Rejected:** comparing a repeat with the stored row (the owner may have edited it since), and a separate request log (a second source of truth to keep in step).

## Data, API and Failure Behaviour
- `V61` is additive apart from deleting invalid links, whose effect on spending is already wrong. It is written to be repeatable.
- **Rollback:** the previous release ignores the new table and column. Trades recorded by it have no facts and are then refused deletion, which is the safe side.
- Every refusal happens before a write or rolls back with it. New codes exist in all four catalogues.

## Risks
- **An API client that rebuilds its date on each retry** now gets 409 instead of the earlier record. No money is recorded twice, and the client learns that the request differed.
- **Older companion builds** do not know `broker_units_exceeded` and show their generic review text.
