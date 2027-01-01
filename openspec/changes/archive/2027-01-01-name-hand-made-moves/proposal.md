# Proposal: Name Hand-Made Moves by Their Destination

> Approved by owner: 2027-01-01 ("I think you could do 3 now it helps")

## Why
Moves detected from notifications and typed as a sentence are named "Pindah saldo ke Jago · Tabungan". A move recorded in the form without a name is stored as "Internal Movement". That text appears as the move's name in its details, in its edit form and in Peta Aliran's rows, and says nothing about the move.

## Expected Outcome
Every move without a name of its own reads "Pindah saldo ke <destination>", whichever way it was recorded.

## What Changes
- `POST /api/movements` without a name uses the same generated name as the other paths.
- `PATCH /api/movements/{id}` generates the name when none is sent, and when the name sent back is the generated one for the old destination.
- Migration `V64` names the moves already stored as "Internal Movement".
- The `notes.movement_default` text is removed.

## Non-goals
- No change to names the owner typed, to amounts, categories or pillars.
- No change to the names of moves made from plans, top-ups or trades.

## Capabilities

### Modified Capabilities
- `internal-movement-api`: how a move without a name is named.

## Impact
Backend movements router, message catalogues, one data migration. In the web list such a move is now titled by its name with the route beneath it, as automatic moves are. No new project capability.
