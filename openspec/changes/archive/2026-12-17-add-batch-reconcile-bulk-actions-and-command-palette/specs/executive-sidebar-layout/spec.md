## MODIFIED Requirements

### Requirement: Workspace Top Bar
From 768 px every signed-in page SHALL start with a sticky 56 px top bar holding only global actions: the Command Palette search trigger with the ⌘K hint, "Sembunyikan saldo", the theme menu, notifications with an unread count and "+ Catat" as the only primary button. The page title and page controls SHALL NOT be in the top bar. Below 768 px the phone header SHALL replace it.

#### Scenario: Search
- **WHEN** the owner opens the Command Palette from the top bar, types "warung", and presses Enter
- **THEN** Transaksi SHALL open with `q=warung` applied and visible

#### Scenario: Search on Transaksi
- **WHEN** the owner presses ⌘K or Ctrl+K on Transaksi or on Beranda
- **THEN** the Command Palette SHALL open with its search combobox focused while the top-bar trigger stays visible on both pages

#### Scenario: Account menu
- **WHEN** the owner opens the account menu from the user button
- **THEN** it SHALL be a menu showing the name and username, "Profil" and "Keluar", operable with ↑/↓, with focus returned to the user button on Esc

#### Scenario: Notifications
- **GIVEN** a monthly report is ready and a plan is due tomorrow, neither seen in this browser
- **WHEN** the owner opens notifications
- **THEN** both SHALL be listed with their date and a link and marked unread, the bell SHALL announce "Notifikasi, 2 baru" before opening and show no count after it

#### Scenario: Hiding balances from the top bar
- **WHEN** the owner presses "Sembunyikan saldo" in the top bar
- **THEN** the button SHALL expose `aria-pressed="true"`, every amount the app masks today SHALL read "Rp ••••••", and Pengaturan › Tampilan SHALL show the same state

#### Scenario: Theme menu
- **WHEN** the owner opens "Tema" and moves with ↓ to "Gelap" and presses Enter
- **THEN** the menu SHALL list Terang, Gelap and Ikuti sistem as radio items with the current one checked, the theme SHALL switch at once, and focus SHALL return to "Tema"

### Requirement: Phone Tab Bar
Below 768 px the app SHALL show a fixed 64 px bottom tab bar plus the safe-area inset with Beranda, Tinjau (with its count), Catat (an accent block with its label, opening capture), Transaksi and Lainnya. The current tab SHALL show `--ink` and a 2 px accent bar at the bar's top edge. Lainnya SHALL open a sheet with the other pages, Notifikasi, Tema and Perintah cepat; "Keluar" lives in Pengaturan. The bar SHALL never hide focused content.

#### Scenario: Reaching every page on a phone
- **WHEN** the owner opens "Lainnya" at 390 px
- **THEN** the sheet SHALL list Analisis, Laporan, Rekening & Kantong, Target & Tagihan, Pengaturan, Notifikasi, Tema and Perintah cepat, without Tanya, Bantuan or Keluar, trap focus while open and return focus to "Lainnya" when closed

#### Scenario: Focus not obscured
- **WHEN** a keyboard user tabs to the last row of a long list at 390 px
- **THEN** the focused row SHALL scroll fully above the tab bar and below the phone header

#### Scenario: Active tab
- **WHEN** the owner is on `/ledger` at 390 px
- **THEN** the Transaksi tab SHALL carry `aria-current="page"` and the 2 px accent bar over the middle half of its top edge, and every tab label SHALL measure at least 4.5:1 against the bar in both themes

#### Scenario: Catat on the tab bar
- **WHEN** the owner taps Catat at 390 px
- **THEN** the capture dialog SHALL open, and the tab SHALL show a 44 × 32 px accent block with a plus and the visible word "Catat"

### Requirement: Global Keyboard Shortcuts
The workspace SHALL support ⌘K/Ctrl+K to open the Command Palette, N to open capture, ? to open "Bantuan & pintasan" and Esc to close the top-most popover, menu, sheet or dialog. Single-key shortcuts, including page keys, SHALL be ignored while typing in a field and SHALL be switchable off in Pengaturan › Tampilan; the choice SHALL persist in the browser. The help SHALL list the global keys and the keys of the open page.

#### Scenario: Typing in a field
- **WHEN** the owner types "n" into a text field
- **THEN** capture SHALL NOT open

#### Scenario: Turning single-key shortcuts off
- **WHEN** the owner turns off "Pintasan satu tombol" in Tampilan and later presses N or ? outside a field
- **THEN** nothing SHALL happen, while ⌘K/Ctrl+K and Esc keep working, and the setting SHALL survive a reload

#### Scenario: Page keys in the help
- **GIVEN** a page that registers its own keys, such as Tinjau
- **WHEN** the owner opens the help on that page and on Beranda
- **THEN** that page's keys SHALL be listed with the page's name only while it is open, and the help SHALL say that single-key shortcuts can be turned off in Pengaturan › Tampilan

#### Scenario: Command palette shortcut
- **WHEN** the owner presses ⌘K or Ctrl+K on any signed-in page, even while focused in a field or with single-key shortcuts off
- **THEN** the Command Palette opens with focus in its combobox and Esc closes it and returns focus

## ADDED Requirements

### Requirement: Command Palette
The workspace SHALL provide an accessible modal Command Palette opened via ⌘K/Ctrl+K, the desktop top-bar trigger, or the phone "Lainnya" sheet. It SHALL filter quick actions, pages, active accounts and pockets, active tags, and a fallback transaction search (`/ledger?q=...`). It SHALL support ArrowUp/ArrowDown, Home/End, Enter, and Escape with combobox/listbox semantics and `aria-activedescendant`.

#### Scenario: Jumping to an account from the Command Palette
- **WHEN** the owner opens the Command Palette, types "GoPay", and presses Enter
- **THEN** the palette closes and navigates to `/accounts?akun=<gopay-id>`

#### Scenario: Running a quick action from the Command Palette
- **WHEN** the owner opens the Command Palette and selects "Pindah saldo" or "Sembunyikan saldo"
- **THEN** the palette closes and triggers the matching workspace action immediately

#### Scenario: Falling back to transaction search
- **WHEN** the owner types a merchant name matching no page, action, account, or tag and presses Enter
- **THEN** the palette closes and navigates to `/ledger?q=<encoded-query>`
