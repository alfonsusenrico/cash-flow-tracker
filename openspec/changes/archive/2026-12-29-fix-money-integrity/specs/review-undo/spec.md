# Spec Delta: review-undo

## ADDED Requirements

### Requirement: Undo Restores Reimbursement Links
Undoing a recategorise, purpose answer, suggestion accept, merge, completion or top-up conversion SHALL restore the reimbursement links that the action removed and recompute their amounts. A link whose other side no longer qualifies SHALL stay removed.

#### Scenario: Recategorised reimbursement undone
- **GIVEN** a reimbursement linked to an expense and then moved to "Pendapatan Lain" in Tinjau
- **WHEN** the owner undoes it
- **THEN** the link SHALL exist again with its earlier amount and the expense SHALL be lowered by it once

#### Scenario: Expense deleted meanwhile
- **GIVEN** the linked expense was deleted after the recategorise
- **WHEN** the owner undoes the recategorise
- **THEN** the category SHALL be restored and no link SHALL be created
