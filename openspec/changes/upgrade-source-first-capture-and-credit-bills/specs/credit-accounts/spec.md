# Spec Delta

## MODIFIED Requirements

### Requirement: Credit Bills Beside Plans
"Tagihan 30 hari" SHALL list unpaid credit bills from `GET /api/credit/bills` as "Tagihan {account}" with the due date and what is left. It SHALL mark them "sudah dihitung di Pengeluaran" ("already counted in Spending") and SHALL NOT add them to Terjadwal. A credit-bill plan SHALL show its full amount and the part counted elsewhere. Each unpaid credit-bill row SHALL offer a separate 1-click "Bayar" action that opens Perpindahan prefilled for that credit account and amount without nesting interactive elements.

#### Scenario: Unpaid SPayLater bill
- **GIVEN** `GET /api/credit/bills?from={today}&to={window_end}&status=open,upcoming,due_today,overdue` returns a bill with `account_name` "SPayLater", `due_date` 11 December and `left_to_pay` 434000, and no plan pays it
- **WHEN** the owner opens `/goals`
- **THEN** "Tagihan 30 hari ke depan" SHALL list "Tagihan SPayLater" on 11 Des with Rp 434.000 and "sudah dihitung di Pengeluaran", the section's count and total and Beranda's Terjadwal SHALL not include it, and activating its sibling "Bayar" button SHALL open Perpindahan with SPayLater as `Ke` and Rp 434.000 filled

#### Scenario: Credit-bill plan
- **GIVEN** a plan line for SPayLater with `plan_amount` 434000, `counted_elsewhere` 434000, `credit_account_id` of SPayLater and the bill's due date
- **WHEN** the owner opens `/goals`
- **THEN** one row SHALL be shown for that bill, the plan's, reading Rp 434.000 with "Rp 434.000 sudah dihitung di Pengeluaran", the bill SHALL not be listed a second time, and activating its sibling "Bayar" button SHALL open Perpindahan with SPayLater as `Ke` and Rp 434.000 filled

#### Scenario: Bills unavailable
- **WHEN** `GET /api/credit/bills` fails or lists an account under `due_dates_unavailable`
- **THEN** the plan rows SHALL still be listed, a failure SHALL be named in one line with "Coba lagi", and an account without due dates SHALL be named with "tanggal jatuh tempo belum diisi"

### Requirement: Paying a Credit Bill
Perpindahan into a credit account SHALL offer "Bayar bulan ini" for the next due bill when one is open, SHALL also offer "Bayar semua utang" whenever total `credit_owed` exceeds that next bill (or when debt exists without a next due bill), SHALL label the submit action "Bayar tagihan" with a credit-bill name placeholder, and SHALL keep the "Biaya / bunga" field.

#### Scenario: Paying the amount left
- **GIVEN** SPayLater's next bill has Rp 434.000 left to pay, due today
- **WHEN** the owner chooses Perpindahan from Jago to SPayLater and "Bayar bulan ini · Rp 434.000", enters a fee of Rp 2.500 and saves
- **THEN** the dialog SHALL have said "Tagihan SPayLater Rp 434.000 jatuh tempo hari ini", use a credit-bill name placeholder, submit via "Bayar tagihan", and `POST /api/movements` SHALL carry `amount` 434000 and `fee` 2500

#### Scenario: Paying all owed bills
- **GIVEN** SPayLater owes Rp 1.314.000 in total and its next bill has Rp 434.000 left to pay
- **WHEN** the owner chooses Perpindahan from a funded account to SPayLater
- **THEN** the dialog SHALL offer both "Bayar bulan ini · Rp 434.000" and "Bayar semua utang · Rp 1.314.000", and activating "Bayar semua utang · Rp 1.314.000" SHALL fill `1.314.000`

#### Scenario: Opened from a due bill
- **WHEN** a caller opens Catat with `openMovementCapture({ targetAccountId: SPayLater, amount: 434000 })`
- **THEN** Perpindahan SHALL show Ke SPayLater and 434.000, and no request SHALL be sent until the owner chooses "Bayar tagihan"

#### Scenario: No open bill
- **WHEN** Ke is a credit account without a next bill and zero owed
- **THEN** neither bill chip SHALL be shown and the dialog SHALL say there is no open bill

## ADDED Requirements

### Requirement: Switching to Credit Bill Payment from Expense Capture
When active credit accounts with a positive owed balance exist and Pengeluaran is set to a liquid account, Catat transaksi SHALL offer a 1-tap action inside Detail tambahan beside debt allocation to switch directly into Perpindahan targeting that credit account with its bill amount prefilled.

#### Scenario: Switching from Pengeluaran details to pay SPayLater
- **GIVEN** SPayLater owes Rp 1.314.000 with Rp 434.000 due next
- **WHEN** the owner opens Detail tambahan in Pengeluaran and activates the SPayLater bill payment action
- **THEN** Catat SHALL switch to Perpindahan with SPayLater selected as `Ke rekening`, a funded liquid account selected as `Dari rekening`, and `434.000` filled in `Nominal (IDR)`
