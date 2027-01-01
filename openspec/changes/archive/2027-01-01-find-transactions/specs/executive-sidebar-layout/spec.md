## MODIFIED Requirements

### Requirement: Command Palette
The workspace SHALL provide an accessible modal Command Palette opened via ⌘K/Ctrl+K, the desktop top-bar trigger, or the phone "Lainnya" sheet. It SHALL filter quick actions, pages, active accounts and pockets each listed once, active tags, and a fallback transaction search (`/ledger?q=...`). Typed words SHALL match in any order. It SHALL support ArrowUp/ArrowDown, Home/End, Enter, and Escape with combobox/listbox semantics and `aria-activedescendant`.

#### Scenario: Jumping to an account from the Command Palette
- **WHEN** the owner opens the Command Palette, types "GoPay", and presses Enter
- **THEN** the palette closes and navigates to `/accounts?akun=<gopay-id>`

#### Scenario: Finding credit transactions
- **WHEN** the owner types "paylater"
- **THEN** the palette SHALL offer "Transaksi kredit / paylater", which opens `/ledger?type=credit`, and every active credit account

#### Scenario: Results follow the typed text
- **GIVEN** accounts with pockets
- **WHEN** the owner types, then changes the text
- **THEN** only matching entries SHALL be listed, each pocket once under its account's name

#### Scenario: Running a quick action from the Command Palette
- **WHEN** the owner opens the Command Palette and selects "Pindah saldo" or "Sembunyikan saldo"
- **THEN** the palette closes and triggers the matching workspace action immediately

#### Scenario: Falling back to transaction search
- **WHEN** the owner types a merchant name matching no page, action, account, or tag and presses Enter
- **THEN** the palette closes and navigates to `/ledger?q=<encoded-query>`
