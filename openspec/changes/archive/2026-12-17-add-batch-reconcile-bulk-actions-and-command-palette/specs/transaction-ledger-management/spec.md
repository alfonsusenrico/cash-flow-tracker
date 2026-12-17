## MODIFIED Requirements

### Requirement: Internal Movement Capture Mode
The canonical Quick Capture form SHALL offer `Pengeluaran`, `Pemasukan`, and `Perpindahan` modes.

#### Scenario: Required behavior and constraints
- **WHEN** an owner selects and submits an internal movement in Quick Capture
- **THEN** the following required behavior and constraints hold:

  The canonical Quick Capture form SHALL offer `Pengeluaran`, `Pemasukan`, and `Perpindahan` modes. Perpindahan SHALL collect a positive amount, distinct eligible liquid source and destination accounts, timestamp with seconds, and optional notes, and SHALL submit through the existing atomic movement creation contract rather than the ordinary transaction endpoint. It SHALL NOT submit transaction-only category, Kakeibo, goal, obligation, or receipt fields. Movement creation SHALL preserve the existing bilateral account-balance and consolidated-ledger behavior.

  Rekening & Kantong SHALL NOT host a separate transfer form; Home movement shortcuts and liquid account tile quick-menu transfer shortcuts SHALL open Quick Capture in Perpindahan mode. Movement editing and deletion from ledger detail SHALL continue to use the atomic movement edit/delete contract.

#### Scenario: Creating an internal movement from Quick Capture
- **WHEN** a user selects `Perpindahan`, chooses two different eligible liquid accounts, enters a positive amount, and saves
- **THEN** the client calls the existing atomic movement creation contract with source, destination, amount, date, and optional notes, and creates no ordinary transaction request

#### Scenario: Rejecting an invalid movement selection
- **WHEN** a user selects the same account as source and destination, or does not provide two eligible accounts or a positive amount
- **THEN** the form identifies the invalid field, focuses the first invalid control, and sends no movement request

#### Scenario: Opening movement capture from Home
- **WHEN** the user activates a Home movement shortcut
- **THEN** Quick Capture opens with `Perpindahan` selected and exposes the canonical movement fields

#### Scenario: Editing an existing ledger movement
- **WHEN** a user opens a consolidated movement row and edits it
- **THEN** the existing atomic movement edit flow updates both linked records while the ledger continues to show one consolidated row

#### Scenario: Opening movement capture from an account tile menu
- **WHEN** the owner chooses "Pindah saldo dari sini" in a liquid account tile's "…" quick menu
- **THEN** Quick Capture opens in `Perpindahan` mode with that account prefilled as the source, without creating a separate transfer modal

## ADDED Requirements

### Requirement: Bulk Transaction Actions on Transaksi
The application SHALL provide an atomic `POST /api/transactions/bulk` endpoint for up to 200 owner-scoped transactions (`set_category`, `add_tags`, `remove_tags`, `mark_reviewed`) and a bulk selection mode on `/ledger`. Movement legs SHALL be rejected with `movement_leg_not_editable` for `set_category`, `add_tags`, and `remove_tags`. Adding tags SHALL roll back with `tag_limit` if any row would exceed 10 tags. `set_category` and `mark_reviewed` SHALL return undo tokens.

#### Scenario: Bulk categorizing expenses with undo
- **GIVEN** two unlinked expenses on Transaksi
- **WHEN** the owner enters bulk selection, selects both rows, applies a matching expense category via "Ubah kategori", and then triggers "Urungkan"
- **THEN** both rows update atomically via `POST /api/transactions/bulk`, become `reviewed`, and undo restores their prior categories

#### Scenario: Bulk adding and removing tags atomically
- **GIVEN** two unlinked transactions where one already carries 9 tags
- **WHEN** the owner submits `add_tags` with 2 new tags for both transactions
- **THEN** `POST /api/transactions/bulk` returns 422 `tag_limit` and neither transaction gains any tag
- **AND** submitting 1 tag succeeds for both, and `remove_tags` removes that tag from both atomically

#### Scenario: Movement leg rejected for bulk category or tags
- **WHEN** a bulk request with `set_category`, `add_tags`, or `remove_tags` includes a movement leg
- **THEN** the server rejects the batch with 409 `movement_leg_not_editable` and changes zero rows

#### Scenario: Existing two-row merge stays available
- **WHEN** the owner chooses "Gabungkan dua transaksi" in Transaksi's "…" menu
- **THEN** the two-row merge selection bar opens with "{n} dari 2 dipilih" and "Gabungkan jadi pindah saldo" unchanged
