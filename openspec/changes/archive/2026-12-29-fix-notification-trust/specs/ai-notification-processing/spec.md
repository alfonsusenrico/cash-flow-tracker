## MODIFIED Requirements

### Requirement: Settled Refund Notifications Resolve As Income
The deterministic notification parser and fact collector SHALL classify settled refund notifications as `income`, taking precedence over embedded payment wording (`Pembayaran`, `Payment`, `paid`), extracting the refunded merchant cleanly with `category_hint = "Refund"`. A settled refund that names the failed order SHALL stay settled. Pending, requested, or failed refund notifications SHALL NOT be classified as settled income or expense.

#### Scenario: ShopeePay settled refund quoting original payment
- **WHEN** `com.shopeepay.id` or `com.shopee.id` posts title `"Pengembalian dana sebesar Rp42.500 berhasil"` and body `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."`
- **THEN** deterministic fact collection resolves `status = "candidate"`, `direction = "income"`, `amount = 42500`, clean counterparty `"Cloud Services"`, and `category_hint = "Refund"`
- **AND** it does not classify the notification as `expense`.

#### Scenario: English payment refund notification
- **WHEN** a supported bank or wallet posts `"Your payment of Rp75.000 to Studio Awan has been refunded."`
- **THEN** deterministic fact collection resolves `direction = "income"` and `amount = 75000` instead of `expense`.

#### Scenario: Pending or failed refund notice is not recorded
- **WHEN** a supported app posts `"Pengembalian dana sebesar Rp42.500 sedang diproses"` or `"Pengembalian dana sebesar Rp42.500 gagal"`
- **THEN** deterministic fact collection marks the notification `ignored` (`hard_noise`) and creates no ledger transaction.

#### Scenario: Older companion sending conflicting outbound hint fails safe
- **WHEN** a settled refund notification arrives with legacy `expected_direction = "out"` from an older companion build
- **THEN** the backend preserves its `conflicting_mobile_direction` guard, parks the event as `needs_review`, and creates no expense transaction.

#### Scenario: Settled refund naming the failed order
- **WHEN** GoPay posts "Pengembalian dana Rp42.500 berhasil karena pesanan gagal"
- **THEN** fact collection resolves `direction = "income"` and `amount = 42500` without a model reading

#### Scenario: Refund still running after a failed order
- **WHEN** a supported app posts "Pengembalian dana Rp42.500 karena pesanan gagal sedang diproses" or "Pengembalian dana Rp42.500 tidak berhasil"
- **THEN** the notification is `ignored` and creates no ledger transaction
