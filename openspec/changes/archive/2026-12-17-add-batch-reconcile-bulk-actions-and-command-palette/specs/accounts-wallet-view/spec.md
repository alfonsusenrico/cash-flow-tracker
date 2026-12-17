## MODIFIED Requirements

### Requirement: Rekening Groups and Tiles
Each tile SHALL open its detail and SHALL show a 24 px mark in the account's colour, the name, one meta line, the balance and, for a product, its gain. A tile SHALL carry at most one note line, in this order: "Melewati limit", "Perlu dicocokkan", "{n} pindah saldo belum lengkap". Outside `Atur urutan` mode, each non-own-balance tile SHALL expose a sibling "…" quick menu (`Cocokkan saldo`, `Sesuaikan saldo`, `Pindah saldo dari sini`, `Lihat transaksi`, or kind-specific actions) without nested interactive controls. A parent and its pockets SHALL be counted once in every total.

#### Scenario: Pocket tile
- **WHEN** the Jago pocket "Makan & Jajan" with Rp 1.489.000 is shown under Per kegunaan
- **THEN** its tile SHALL read "Makan & Jajan", "Kantong di Jago" and Rp 1.489.000, and activating it SHALL open its detail

#### Scenario: Readable mark
- **WHEN** an account's chosen colour is light
- **THEN** its mark's initials SHALL be ink instead of white, so they reach 4.5:1

#### Scenario: Parent counted once
- **GIVEN** a parent with Rp 100.000 of its own and two pockets of Rp 400.000 and Rp 500.000
- **WHEN** the groups are shown
- **THEN** the group totals SHALL include Rp 1.000.000 once, with the own balance as a tile "saldo di luar kantong"

#### Scenario: Quick menu on a liquid tile
- **WHEN** the owner activates the "…" menu button on the "GoPay" tile outside `Atur urutan` mode
- **THEN** the menu opens without opening the detail dialog and offers "Cocokkan saldo", "Sesuaikan saldo", "Pindah saldo dari sini", and "Lihat transaksi", with zero nested buttons

#### Scenario: Quick menu hidden in reorder mode
- **WHEN** `Atur urutan` mode is active
- **THEN** tile quick-action "…" buttons SHALL NOT be rendered
