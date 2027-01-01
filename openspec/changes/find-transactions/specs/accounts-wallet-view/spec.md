## MODIFIED Requirements

### Requirement: Account Detail Dialog
A tile SHALL open a centered 560 px dialog, a bottom sheet on phones, with the account's figure, a label and value list, its pockets or products, "Juga dilaporkan" and the last four transactions with "Lihat di Transaksi", which opens Transaksi filtered by the account. Its footer SHALL show one primary action, one secondary action and the other supported actions under "Lainnya". It SHALL be openable from other pages and SHALL return focus to its opener.

#### Scenario: Product actions
- **WHEN** the owner opens a unit-tracked stock
- **THEN** "Beli" SHALL be primary, "Jual" secondary, and "Perbarui nilai", "Sesuaikan saldo", "Ubah kantong" and "Arsipkan" SHALL be under "Lainnya"

#### Scenario: Recent expense in red
- **WHEN** the detail lists an expense of Rp 30.000
- **THEN** it SHALL read "−Rp 30.000" in the expense colour

#### Scenario: Deep link
- **WHEN** the owner opens `/accounts?akun=<id>` for an archived or unknown account
- **THEN** no dialog SHALL open and the parameter SHALL be cleared
