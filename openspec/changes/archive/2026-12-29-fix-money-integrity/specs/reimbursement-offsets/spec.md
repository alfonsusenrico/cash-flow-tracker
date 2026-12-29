# Spec Delta: reimbursement-offsets

## ADDED Requirements

### Requirement: Links Follow Every Classification Path
Moving a linked reimbursement to a category that does not offset spending SHALL remove its links and recompute the links that shared its expenses, whichever path moved it: Transaksi bulk actions, Tinjau, an accepted history suggestion or a purpose answer. An expense that becomes the outgoing leg of an investment top-up SHALL lose its links in the same way.

#### Scenario: Bulk recategorise in Transaksi
- **GIVEN** a Rp 80.000 reimbursement linked to a Rp 100.000 expense
- **WHEN** the owner moves the reimbursement to "Pendapatan Lain" with a bulk action
- **THEN** the link SHALL be removed, the expense SHALL count Rp 100.000 and income SHALL rise by Rp 80.000

#### Scenario: Another reimbursement takes the freed room
- **GIVEN** two reimbursements linked to one expense, the second holding less than its amount
- **WHEN** the first is moved to an ordinary income category in Tinjau
- **THEN** the second SHALL be recomputed and hold up to its full amount

### Requirement: Stored Invalid Links Are Removed
The schema migration SHALL remove links whose expense is not a plain expense or whose reimbursement does not offset spending, and SHALL recompute the remaining links of the affected owners by the allocation rule. Links of other owners SHALL NOT change.

#### Scenario: Invalid link in an existing database
- **GIVEN** a stored link whose reimbursement is now in "Gaji", and a valid link on the same expense that holds less than its reimbursement
- **WHEN** the migration runs
- **THEN** the invalid link SHALL be gone and the valid link SHALL hold what the allocation rule gives it
