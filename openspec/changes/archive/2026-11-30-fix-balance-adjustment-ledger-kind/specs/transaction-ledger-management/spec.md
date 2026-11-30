## ADDED Requirements

### Requirement: Balance adjustments are not classified as internal movements
A single-account transaction with `system_key = "balance_adjustment"` or `is_excluded_from_budget = true` (and no movement linkage or movement category) SHALL NOT be classified as a movement in ledger type filters, `type_counts`, or row presentation. It SHALL appear under `Semua` and its account's list with its own account, category, neutral signed amount, and editable single-account dialog, without `"Pasangan belum ditemukan"`.

#### Scenario: Balance adjustment on Semua shows account and category without partner warning
- **GIVEN** a positive Rp 16 balance adjustment (`Penyesuaian Saldo`, `is_excluded_from_budget = true`, `movement_id = null`) on `"Jago · Main Pocket"`
- **WHEN** the ledger renders the row under `Semua`
- **THEN** `rowKind` SHALL be `"adjustment"`, `routeIncomplete` SHALL be `false`, the meta line SHALL show `"Jago · Main Pocket"` (never `"Pasangan belum ditemukan"`), the category column SHALL show `"Penyesuaian Saldo"`, the status column SHALL show `"Penyesuaian saldo"` / `"Balance adjustment"`, and the amount SHALL show `"+Rp 16"` in neutral ink

#### Scenario: Balance adjustment is excluded from Pindah saldo, Pengeluaran, and Masuk tabs
- **GIVEN** a user with one expense, one paired movement, and one balance adjustment in the same period
- **WHEN** `GET /api/transactions?include=type_counts` and `GET /api/transactions?type=movement` are requested
- **THEN** `type_counts.movement` SHALL equal `1` (excluding the balance adjustment), `type=movement` SHALL NOT return the balance adjustment, and unfiltered `Semua` SHALL return all three rows

#### Scenario: Balance adjustment detail dialog shows single-account facts and allows editing
- **WHEN** the owner opens a balance adjustment in `TransactionDialog`
- **THEN** the dialog SHALL display `Jenis: Penyesuaian saldo` and the account name with no `Dari / Ke / Status pasangan` fields, and clicking `Ubah` SHALL open `TransactionEditDialog`
