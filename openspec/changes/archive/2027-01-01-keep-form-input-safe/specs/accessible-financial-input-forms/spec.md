## ADDED Requirements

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
