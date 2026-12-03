## ADDED Requirements

### Requirement: Filter dialog supports custom start and end dates
`LedgerFilterDialog` SHALL allow selecting a custom start date (`from`) and end date (`to`), switch the period to `all` when a custom date is set, clear custom dates when switching to a cycle or calendar month or resetting filters, and block submission with an accessible error when the start date is after the end date.

#### Scenario: Applying a custom date range filters Transaksi and shows a removable chip
- **WHEN** the owner opens `Filter transaksi`, enters start date `2026-11-01` and end date `2026-11-10`, and clicks `Terapkan`
- **THEN** the URL SHALL contain `from=2026-11-01T00:00:00+07:00` and `to=2026-11-10T23:59:59+07:00` with `period=all` (omitted), `GET /api/transactions` SHALL receive `from_date` and `to_date`, and the toolbar SHALL display a removable date-range chip

#### Scenario: Invalid reversed date range is rejected cleanly
- **WHEN** the owner enters start date `2026-11-15` and end date `2026-11-01` and attempts to apply
- **THEN** the dialog SHALL stay open, mark the date input `aria-invalid="true"`, and display an accessible error message without modifying the URL
