## ADDED Requirements

### Requirement: Decimal-Safe On-Device Parsing and Backend Parity
`NotificationProcessor.extractDetectionSummary` SHALL parse Indonesian and English formatted IDR amounts via `CaptureClassifier.parseIdrAmount` so decimal cents are never multiplied by 100, SHALL require `MOVE_VERB_PATTERN` for single-pocket Bank Jago moves, SHALL recognise Jago outbound transfers, myBCA RDN movements, and Stockbit deposit confirmations, and SHALL scope GoPay outbound/inbound patterns to GoPay/Gojek packages with `"Transfer Masuk"` for inbound GoPay alerts.

#### Scenario: Cent-formatted Jago or ShopeePay amount does not multiply by 100
- **WHEN** a Bank Jago notification states `"You've moved Rp500.000,00 from My Emergency Fund Pocket to your Tabungan Pocket."`
- **THEN** `extractDetectionSummary` SHALL extract `expectedAmount = 500000.0` (not `50000000.0`) and `expectedDirection = "internal"`

#### Scenario: Non-move Jago pocket wording does not assume internal transfer from Main Pocket
- **WHEN** a Bank Jago notification states `"Rp250.000 has been added into your Tabungan Pocket."` without a move verb
- **THEN** `extractDetectionSummary` SHALL NOT classify it as a deterministic single-pocket internal transfer from `Bank Jago`

#### Scenario: Jago transfer out, BCA RDN, and Stockbit deposit parse cleanly on device
- **WHEN** Jago reports `"You've transferred Rp625.000 to RAKA PURNAM."`, myBCA reports `"RDN earning of IDR 225,180.00 at Account Transfer category."`, or Stockbit reports `"Dana kamu senilai Rp225,180 sudah dapat digunakan"`
- **THEN** `extractDetectionSummary` SHALL extract the exact whole-rupiah amounts (`625000.0`, `225180.0`, `225180.0`) with matching directions (`out`, `in`, `in`)

### Requirement: Monitored Bibit Package Registration
`FinancialSourceRegistry`, `AndroidManifest.xml` `<queries>`, and `ActivityFilter` SHALL register Bibit (`com.bibit.bibitid`, institution `bibit`). `CaptureClassifier` SHALL keep unsettled or promotional Bibit alerts local (`KEEP_LOCAL`) and mark settled Bibit notifications carrying an IDR amount as `SEND`.

#### Scenario: Settled Bibit notification is sent while promo stays local
- **WHEN** `com.bibit.bibitid` posts `"Pembelian Reksa Dana Pasar Uang Rp500.000 berhasil"`
- **THEN** `CaptureClassifier.classify` SHALL return `CaptureOutcome.SEND`
- **WHEN** `com.bibit.bibitid` posts `"Promo cashback reksa dana hingga Rp50.000"`
- **THEN** `CaptureClassifier.classify` SHALL return `CaptureOutcome.KEEP_LOCAL`
