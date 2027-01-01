## MODIFIED Requirements

### Requirement: Goal and Debt Dialogs
Goals and debts SHALL open in centered 560 px dialogs (bottom sheets below 768 px): "Ubah target tabungan", "Buat target tabungan baru", "Ubah utang", "Tambah utang" and "Pembayaran: {name}". Each SHALL keep today's fields, validation, confirmations and requests, trap focus, close with Esc after any unsaved change is confirmed, and return focus to its opener. A problem with a field SHALL be shown under that field.

"Pembayaran: {name}" SHALL open on the recorded expenses that may be this debt's payment, each with its date at every width, those of exactly the instalment's amount first and marked. It SHALL NOT offer to record a payment on that view except through "Catat pembayaran baru", which opens the manual form. Without any recorded expense to link, the manual form SHALL open directly.

#### Scenario: Archiving a goal
- **WHEN** the owner chooses "Arsipkan" in "Ubah target tabungan" and confirms
- **THEN** `DELETE /goals/{id}` SHALL be sent once, the confirmation SHALL say that account balances do not change, and focus SHALL return to the goal list

#### Scenario: Paying a debt
- **WHEN** the owner opens "Ubah utang" for "Cicilan Motor" and chooses "Kaitkan atau catat pembayaran"
- **THEN** "Pembayaran: Cicilan Motor" SHALL list recorded expenses to link, and no button on that view SHALL record a new expense

#### Scenario: Recording a payment the phone missed
- **WHEN** the owner chooses "Catat pembayaran baru"
- **THEN** the account and the amount SHALL be shown with "Catat pembayaran", and "Kembali" SHALL return to the list
