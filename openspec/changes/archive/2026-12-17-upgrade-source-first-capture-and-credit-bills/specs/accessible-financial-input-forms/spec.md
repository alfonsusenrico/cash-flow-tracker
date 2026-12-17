# Spec Delta

## ADDED Requirements

### Requirement: Source-First Account Selection and Smart Defaults
Catat transaksi SHALL render account selection (`Bayar dari`, `Masuk ke`, or `Arah perpindahan`) above `Nominal (IDR)` in every mode. When no caller default is provided, Catat SHALL remember the last-used account per mode in browser storage and SHALL skip `Rp 0` liquid accounts in favor of a funded liquid account when one exists.

#### Scenario: Skipping a zero-balance account on open
- **GIVEN** the owner has Cash with Rp 0 and BCA with Rp 500.000
- **WHEN** the owner opens Catat transaksi in Pengeluaran or Perpindahan without a caller default
- **THEN** the account picker SHALL appear above `Nominal (IDR)` and SHALL preselect BCA instead of Cash

#### Scenario: Remembering the last-used source per mode
- **GIVEN** the owner previously saved a Pengeluaran from GoPay and a credit-bill payment from Bayar Kredit
- **WHEN** the owner later opens Catat transaksi in Pengeluaran and in Perpindahan targeting SPayLater
- **THEN** Pengeluaran SHALL preselect GoPay (while funded) and the SPayLater payment SHALL preselect Bayar Kredit

#### Scenario: Opening from a due bill without a caller source
- **GIVEN** Cash holds Rp 40.000, Bayar Kredit holds Rp 500.000, and SPayLater has a Rp 434.000 bill due
- **WHEN** Catat opens with `targetAccountId` SPayLater and `amount` 434.000
- **THEN** Perpindahan SHALL preselect Bayar Kredit as `Dari rekening` instead of Cash

### Requirement: Live Inline Balance Validation Across Capture and Edit Forms
Liquid spending and liquid-source movement forms SHALL show the effective source account's available balance or remaining balance after the entered amount, resolving parent accounts to their effective default pocket. Entering an amount above available balance SHALL show an inline alert and disable submission without clearing the typed digits. Edit dialogs SHALL account for the existing debit on the same account and SHALL only block edits that take more money than the row already debited.

#### Scenario: Typing above available liquid balance in Catat
- **GIVEN** Cash holds Rp 40.000 and BCA holds Rp 500.000
- **WHEN** the owner chooses Cash in Pengeluaran and types 150.000
- **THEN** Catat SHALL show an inline balance alert naming available balance and shortfall, keep `150.000` in the input, and disable submit; switching `Bayar dari` to BCA SHALL clear the alert and show remaining Rp 350.000

#### Scenario: Parent account resolves to its default pocket balance
- **GIVEN** BCA has default pocket Utama with Rp 300.000 and pocket Harian with Rp 50.000
- **WHEN** the owner selects BCA as the source in Perpindahan and types 320.000
- **THEN** the inline check SHALL evaluate against Utama's Rp 300.000 and alert that Rp 320.000 exceeds available balance

#### Scenario: Editing an existing debit respects already-taken funds
- **GIVEN** a Rp 470.000 movement from Bayar Kredit whose remaining balance is Rp 30.000
- **WHEN** the owner opens Ubah pindah saldo without raising the amount above Rp 500.000
- **THEN** the dialog SHALL allow saving `470.000` and SHALL show an inline over-balance alert only if the amount exceeds Rp 500.000

#### Scenario: Credit purchases remain warning-only
- **GIVEN** SPayLater has Rp 1.686.000 limit left
- **WHEN** the owner enters Rp 1.806.000 in Pengeluaran under Bayar nanti (kredit)
- **THEN** the form SHALL keep its warning visible and SHALL allow saving without blocking submission

### Requirement: Balance-Aware Quick Amount Chips
Quick amount chips in Catat transaksi SHALL adapt to the active mode and source account balance. Liquid Pengeluaran SHALL disable `+10k` to `+500k` increments that would exceed available balance and SHALL offer a `Semua` chip for the full spendable balance. Liquid-source Perpindahan SHALL offer `25%`, `50%`, and `Semua` chips derived from the source balance.

#### Scenario: Liquid expense chips cap at available balance
- **GIVEN** Cash holds Rp 40.000
- **WHEN** the owner views Pengeluaran with Cash selected
- **THEN** `+10k` and `+20k` SHALL be enabled, `+50k`, `+100k`, and `+500k` SHALL be disabled, and activating `Semua` SHALL fill `40.000`

#### Scenario: Liquid transfer chips use balance shares
- **GIVEN** Jago holds Rp 200.000 as `Dari rekening`
- **WHEN** the owner views Perpindahan
- **THEN** the quick chips SHALL offer `25%` (50.000), `50%` (100.000), and `Semua` (200.000)

#### Scenario: Income and credit expenses keep unconstrained additive chips
- **WHEN** the owner selects Pemasukan or a credit account in Pengeluaran
- **THEN** all `+10k` through `+500k` chips SHALL remain enabled and `Semua` SHALL NOT be shown
