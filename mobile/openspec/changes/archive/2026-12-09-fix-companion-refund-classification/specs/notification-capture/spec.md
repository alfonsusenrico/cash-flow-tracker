# Spec Delta: notification-capture

## ADDED Requirements

### Requirement: Settled Refund Notifications Classify As Inbound Income
The on-device parser and capture classifier SHALL classify settled refund notifications as `income` (`expectedDirection = "in"`) with `SEND` outcome and clean merchant extraction, taking precedence over embedded payment wording (`Pembayaran`, `Payment`, `paid`). GoPay payment patterns SHALL run only for GoPay packages, and pending or failed refund notices SHALL NOT be recognised as settled transactions.

#### Scenario: ShopeePay settled refund quoting original payment is sent as income
- **WHEN** `com.shopeepay.id` or `com.shopee.id` posts title `"Pengembalian dana sebesar Rp42.500 berhasil"` and body `"Pembayaran sebesar Rp42.500 ke Cloud Services telah dikembalikan."`
- **THEN** `NotificationProcessor` returns `isFinancial = true`, `eventClass = "income"`, `expectedDirection = "in"`, `expectedAmount = 42500.0`, `expectedCounterparty = "Cloud Services"`, and `sourceAccount = "ShopeePay"`
- **AND** `CaptureClassifier` gives it `SEND` (`RECOGNISED_TRANSACTION`).

#### Scenario: English payment refund is sent as income
- **WHEN** Bank Jago or ShopeePay posts `"Your payment of Rp75.000 to Studio Awan has been refunded."`
- **THEN** `NotificationProcessor` and `CaptureClassifier` resolve `expectedDirection = "in"` and `SEND`, never `expectedDirection = "out"`.

#### Scenario: Pending or failed refund is kept locally and not sent as income or expense
- **WHEN** ShopeePay posts `"Pengembalian dana sebesar Rp42.500 sedang diproses"` or `"Pengembalian dana sebesar Rp42.500 gagal"`
- **THEN** `NotificationProcessor` returns `isFinancial = false`
- **AND** `CaptureClassifier` gives it `KEEP_LOCAL` (`HARD_NOISE`) and does not send it.

#### Scenario: Ordinary GoPay payment still classifies as outbound expense
- **WHEN** `com.gojek.gopay` posts `"Pembayaran sebesar Rp25.000 ke Kedai Awan berhasil"`
- **THEN** `NotificationProcessor` still returns `eventClass = "expense"`, `expectedDirection = "out"`, and `sourceAccount = "GoPay"`.
