# accessible-financial-input-forms Specification

## Purpose
Defines consistent, accessible interaction and validation behavior for every financial data-entry form across desktop and mobile presentations.

## Requirements

### Requirement: Semantic Financial Forms
Every financial input flow SHALL use a semantic form with a submit action and SHALL provide each control with a programmatically associated label, stable name, appropriate input mode, and autocomplete value when applicable. Pressing Enter from a compatible field SHALL submit the form once.

#### Scenario: Submitting with the keyboard
- **WHEN** a keyboard user completes a valid financial form and presses Enter from an amount or text field
- **THEN** the same validated submission runs as when the visible submit button is activated

### Requirement: Actionable Validation and Submission Feedback
Forms SHALL validate required and cross-field constraints before submission, associate each error with its control, announce asynchronous errors and success states, focus the first invalid control, and prevent duplicate submission while a request is pending. User-entered values SHALL remain available after a failed request.

#### Scenario: Correcting multiple invalid fields
- **WHEN** a user submits a form with an invalid amount and missing account
- **THEN** both controls expose their errors, the first invalid control receives focus, and no request is sent

#### Scenario: Preserving input after server rejection
- **WHEN** a server rejects a completed form for a financial constraint
- **THEN** the error is announced and the user's entered values remain available for correction

### Requirement: Accessible Modal and Bottom-Sheet Focus
Each modal or bottom sheet SHALL have a unique accessible name, move focus to a meaningful initial element, contain sequential focus while open, close with Escape when safe, restore focus to its trigger, prevent background scrolling, and contain overscroll. Motion SHALL honor reduced-motion preferences.

#### Scenario: Completing a dialog with keyboard focus
- **WHEN** a keyboard user opens and closes a financial modal
- **THEN** focus remains inside while open and returns to the opening control after close

### Requirement: Accessible Choice Controls
Icon-only actions and visual color, icon, category, account, and segmented-choice controls SHALL expose an accessible name, selected state, disabled state, and keyboard-operable target of adequate size without relying on color alone.

#### Scenario: Selecting a category color without vision
- **WHEN** a screen-reader user navigates the category color choices
- **THEN** each choice announces its name and current selected state

### Requirement: Canonical Responsive Form Behavior
Each financial action SHALL have one canonical state and validation contract reused by desktop modal and mobile bottom-sheet presentations.

#### Scenario: Required behavior and constraints
- **WHEN** an owner uses a financial action form on desktop or mobile
- **THEN** the following required behavior and constraints hold:

  Each financial action SHALL have one canonical state and validation contract reused by desktop modal and mobile bottom-sheet presentations. Entry points MAY choose different responsive layouts but SHALL expose equivalent fields, defaults, errors, and results. Quick Capture SHALL expose keyboard-operable `Pengeluaran`, `Pemasukan`, and `Perpindahan` choices with programmatically exposed selected state. Selecting Perpindahan SHALL show movement-specific source and destination controls and use the atomic movement contract without submitting fields from another mode.

#### Scenario: Opening movement capture from Home or global navigation
- **WHEN** the user opens movement capture from a Home shortcut or the global movement action
- **THEN** Quick Capture opens with Perpindahan selected and exposes the same fields, date behavior, validation, and submission contract

#### Scenario: Operating Quick Capture modes with a keyboard
- **WHEN** a keyboard user moves among the three Quick Capture choices and selects Perpindahan
- **THEN** the selected state is announced, movement fields become available, and expense/income-only fields are not submitted

#### Scenario: Using movement capture on mobile
- **WHEN** a user selects Perpindahan in Quick Capture's mobile bottom sheet
- **THEN** source, destination, amount, timestamp, notes, errors, and submission remain available through the same accessible movement contract

### Requirement: Investment Position Choices Match Trade-Only Contract
Generic movement and non-posting transfer-plan forms SHALL offer only eligible liquid accounts as source or destination. They SHALL explain that investment positions are changed through Beli/Jual, while liquid investment-funding accounts remain selectable.

#### Scenario: Selecting movement accounts
- **WHEN** the user opens a generic movement form while both liquid accounts and investment positions exist
- **THEN** only eligible liquid accounts are offered and the form explains that investment positions use Beli/Jual

#### Scenario: Configuring recurring or payroll transfer accounts
- **WHEN** the user configures a generic non-posting transfer plan
- **THEN** investment positions are not selectable as source or destination, while liquid funding accounts remain selectable

### Requirement: Deposit Principal Entry
The account and pocket forms SHALL represent a deposit position using its opening principal. They SHALL NOT ask for an annual interest rate unless the backend persists and calculates that rate under a distinct contract. Existing deposit records SHALL remain unchanged by this form correction.

#### Scenario: Creating a deposit pocket
- **WHEN** a user chooses Deposito for a new investment pocket and enters the opening principal
- **THEN** the form sends that principal as the opening value without submitting it as an average purchase price or annual interest rate

### Requirement: Concise Labels and Accessible Contextual Help
Every active financial input form SHALL keep a concise persistent label for each control and SHALL avoid captions that restate the label, section title or evident operation. Guidance for an unusual field or domain concept SHALL be one visible hint line under its control, programmatically associated with it. Validation, outcomes, destructive consequences and financial warnings SHALL stay visible when relevant and never depend on hover.

#### Scenario: Required behavior and constraints
- **WHEN** an owner reads or interacts with a financial input form
- **THEN** the following required behavior and constraints hold:

  Every active financial input form SHALL keep a concise persistent label for each control and SHALL avoid visible captions that merely restate the label, section title, or evident operation. Guidance required only to explain an unusual field or domain concept SHALL be one hint line under the control, referenced by `aria-describedby`. No information icon or hover-only explanation SHALL be used. Essential validation, transaction outcomes, destructive consequences, and financial warnings SHALL remain visible when relevant.

#### Scenario: Opening field guidance without a pointer
- **WHEN** a keyboard or touch user reaches "Pilar Kakeibo", "Kaitkan ke target", "Bayar tagihan / utang" or "Biaya / bunga" in Catat
- **THEN** its hint line SHALL be visible under the control and announced with it, without any extra control to open

#### Scenario: Correcting an invalid amount
- **WHEN** an amount fails validation
- **THEN** the error remains visibly adjacent to its labelled field and is not hidden in a hint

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

### Requirement: Amount Fields Read What Was Meant
Every rupiah amount field SHALL turn typed or pasted text into a whole amount grouped for the account's region, or refuse it. "rb", "ribu" and "k" SHALL multiply by a thousand, "jt" and "juta" by a million, with either decimal mark. A currency prefix, spaces and a leading sign SHALL be ignored, and cents SHALL be dropped. A fraction under 1.000 without a unit and leftover letters SHALL be refused under the field with an example, and the form SHALL NOT be sent while the field is unclear.

#### Scenario: Pasting an amount with cents
- **WHEN** the owner pastes "Rp 25.000,00" into an amount field of an Indonesian account
- **THEN** the amount SHALL be 25.000

#### Scenario: Typing a shortened amount
- **WHEN** the owner types "1,5jt" or "1.5jt"
- **THEN** the field SHALL read "1.500.000"

#### Scenario: Unclear amount
- **WHEN** the owner types "1,5" and submits
- **THEN** no request SHALL be sent, the field SHALL keep "1,5" and take focus, and an example of a clear amount SHALL show under it

#### Scenario: Removing digits
- **WHEN** the owner removes the last digit of "1.500"
- **THEN** the field SHALL read "150"

### Requirement: A Changed Form Asks Before Closing
Closing a dialog with Esc, its close button or a tap outside SHALL ask "Buang isian ini?" when a field of it holds a value the owner changed, with "Lanjut isi" focused and "Buang" beside it. "Batal" SHALL close at once. A press that starts inside the dialog and ends outside SHALL NOT close it. Filters and searches SHALL close without asking.

#### Scenario: Tapping outside a filled form
- **WHEN** the owner has typed a name in "Tambah rekening" and taps outside
- **THEN** the dialog SHALL stay open and ask, and "Lanjut isi" SHALL return to the form with the name kept

#### Scenario: Nothing was changed
- **WHEN** the owner opens "Ubah transaksi" and presses Esc without changing anything
- **THEN** the dialog SHALL close without asking

#### Scenario: Selecting text past the edge
- **WHEN** the owner drags a text selection from a field to outside the dialog
- **THEN** the dialog SHALL stay open

### Requirement: A Save Without a Connection Fails Visibly
A save made without a connection SHALL fail at once, say that there is no connection, and keep the typed values. Nothing SHALL be sent later by itself. When a save finishes after its form was closed, the result SHALL be announced and no other open form SHALL close.

#### Scenario: Saving offline
- **WHEN** the owner saves an expense without a connection
- **THEN** the form SHALL stay open with its values and say there is no connection, and saving again when connected SHALL record it once

#### Scenario: Closing during a slow save
- **WHEN** the owner closes Catat while it is saving and opens it again
- **THEN** a message SHALL say the first entry was saved and the new form SHALL stay open

### Requirement: Names Are Easy to Reach
"Catat transaksi" SHALL show the name directly after the amount, outside "Detail tambahan". "Ubah transaksi" SHALL show the name before the account and the amount.

#### Scenario: Naming a new expense
- **WHEN** the owner opens "Catat transaksi" for an expense
- **THEN** the name field SHALL be visible without opening "Detail tambahan"

### Requirement: Account Choices Show the Balance They Spend
An account choice that records to a default pocket SHALL show that pocket's balance, the same balance the line under the amount uses. The group heading SHALL keep the account's total.

#### Scenario: Bank with a default pocket
- **GIVEN** "BCA" holds Rp 17.000.000 in all and its default pocket "Utama" holds Rp 6.000.000
- **WHEN** the owner opens the account list in Catat
- **THEN** the choice naming "Utama" SHALL show Rp 6.000.000 and the heading SHALL show the total
