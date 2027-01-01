## MODIFIED Requirements

### Requirement: Persistent Left-Hand Executive Sidebar Navigation
From 768 px the web app SHALL show a persistent left sidebar: the brand row, the pages in three labelled groups in the order of `tactile-pulse-ui`, and a foot with Pengaturan and the user button. The current page SHALL have a neutral fill and a straight accent selection bar and expose `aria-current="page"`. Tinjau and Analisis SHALL carry muted counts that are also announced in words.

#### Scenario: Required behavior and constraints
- **WHEN** an owner navigates the desktop dashboard
- **THEN** the following required behavior and constraints hold:

  1. The 56 px brand row SHALL show the 24 px accent mark, "CashFlow" in Manrope and the collapse button. It SHALL NOT contain an avatar, a quick-capture button, a theme toggle or a balance-privacy toggle; search, "Sembunyikan saldo", theme, notifications and "+ Catat" SHALL reside in the workspace top bar.
  2. `nav` "Menu utama" SHALL list, under the uppercase 12 px labels HARIAN, RINGKASAN and SIMPANAN: `Beranda` `/`, `Tinjau` `/review`, `Transaksi` `/ledger`; `Analisis` `/insights`, which is also the current page on `/laporan`; `Rekening & Kantong` `/accounts`, `Target & Tagihan` `/goals`, `Split bill` `/split-bill`, each with its icon.
  3. Nav items SHALL be 36 px high with a 6 px radius. The current item SHALL have the `--s2` fill, `--ink` text and a straight 2 × 20 px `--accent` bar 8 px left of its fill, and SHALL NOT use an accent fill, a coloured border or a coloured text.
  4. `Tinjau` SHALL show the review attention count and `Analisis` a 1 while the latest report is ready and still fresh by the rule the report-ready notice uses today. Both counts SHALL be 12 px `--muted` text at the item's right and SHALL also be announced in words in the link's accessible name.
  5. The foot, under a 1 px line, SHALL show `Pengaturan` (`/settings`) and the user button with a 32 px initials avatar, the owner's name and username, which opens the account menu. It SHALL NOT show the companion status or a `Bantuan` entry.

#### Scenario: Navigating via streamlined sidebar
- **WHEN** the user navigates between views using the left sidebar at 1440 px
- **THEN** the sidebar shows the three group labels and the seven links in order, the current link with `aria-current="page"`, the grey fill and the 2 × 20 px accent bar, the muted counts, Pengaturan and the user button, and no companion status, Bantuan, quick-capture button or theme toggle

#### Scenario: Logging out from user identity card
- **WHEN** the user chooses "Keluar" in the account menu opened from the sidebar's user button
- **THEN** the active session terminates and redirects to the login screen

#### Scenario: Tanya in the AI group
- **WHEN** the owner opens any page at 1440 px, or opens a bookmarked `/tanya`
- **THEN** the sidebar SHALL show no AI group and no Tanya link, and `/tanya` SHALL redirect to Beranda

#### Scenario: No coral pill
- **WHEN** the computed styles of the current nav item are read in both themes
- **THEN** its background SHALL be `--s2`, its text `--ink`, its border none, and the only accent-coloured element SHALL be the 2 × 20 px bar

### Requirement: Phone Tab Bar
Below 768 px the app SHALL show a fixed 64 px bottom tab bar plus the safe-area inset with Beranda, Tinjau (with its count), Catat (an accent block with its label, opening capture), Transaksi and Lainnya. The current tab SHALL show `--ink` and a 2 px accent bar at the bar's top edge. Lainnya SHALL open a sheet with the other pages and Palet perintah; notifications are on the header's bell, the theme is in Pengaturan, and "Keluar" lives in Pengaturan. The bar SHALL never hide focused content.

#### Scenario: Reaching every page on a phone
- **WHEN** the owner opens "Lainnya" at 390 px
- **THEN** the sheet SHALL list Analisis, Rekening & Kantong, Target & Tagihan, Split bill, Pengaturan and Palet perintah, without Tanya, Bantuan or Keluar, trap focus while open and return focus to "Lainnya" when closed

#### Scenario: Focus not obscured
- **WHEN** a keyboard user tabs to the last row of a long list at 390 px
- **THEN** the focused row SHALL scroll fully above the tab bar and below the phone header

#### Scenario: Active tab
- **WHEN** the owner is on `/ledger` at 390 px
- **THEN** the Transaksi tab SHALL carry `aria-current="page"` and the 2 px accent bar over the middle half of its top edge, and every tab label SHALL measure at least 4.5:1 against the bar in both themes

#### Scenario: Catat on the tab bar
- **WHEN** the owner taps Catat at 390 px
- **THEN** the capture dialog SHALL open, and the tab SHALL show a 44 × 32 px accent block with a plus and the visible word "Catat"
