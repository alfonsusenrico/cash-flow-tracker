# Design: Name Hand-Made Moves by Their Destination

## Context
`movement_linkage.movement_name` already names linked, paired and typed moves. Only the movements router used its own placeholder.

## Decisions
- **D1. Reuse `movement_name`.** Rejected: naming the move in the web only. Peta Aliran, search and the review page read the stored name, so each would need its own rule.
- **D2. A generated name follows the destination.** The edit form sends the current name back. When it is empty or equals the generated name of the old destination, the name is generated for the new one. If the move already had its generated name, the edit is not logged as the owner renaming it, so nothing is learned from it. A typed name is always kept.
- **D3. Rename stored placeholders once.** `V64` changes only `name` and `updated_at`, only for `source = 'movement'` rows named exactly "Internal Movement". It is safe to run again.

## Failure and rollback
The migration runs before the new version starts. Older code reads the new names without change. The old value was one constant, so nothing is lost.

## Risks
A generated name is stored text: renaming an account later does not change it. Automatic moves already behave this way.
