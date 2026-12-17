## ADDED Requirements

### Requirement: Indonesian Transfer Verbs and Credit-Bill Payment Phrasing in Text Capture
Deterministic text-capture parsing SHALL treat `transfer`, `tf`, and `geser` with `ke` as own-account movements when the target resolves to an owned account (excluding `transfer masuk`, which SHALL remain income), and SHALL treat `bayar`/`byr`/`lunasi` targeting an owned active credit account (not introduced as a payment method via `pakai`/`pake`/`via`/`dari`) as a credit-bill movement into that credit account funded by a liquid source.

#### Scenario: Shorthand transfer between own pockets
- **GIVEN** the owner has active pockets `Jago Gopay` and `Jago Tabungan`
- **WHEN** the owner submits `"tf 150rb dari jago gopay ke tabungan"`
- **THEN** the backend SHALL record a Rp 150.000 bilateral movement `Jago Gopay -> Jago Tabungan`
- **AND** neither leg SHALL count as spending or income

#### Scenario: External transfer to another person stays an expense
- **GIVEN** `Budi` is not an owned account
- **WHEN** the owner submits `"transfer 100rb ke Budi dari BCA"`
- **THEN** deterministic parsing SHALL NOT force the capture into an own-account movement
- **AND** `"transfer masuk 500rb ke BCA"` SHALL continue parsing as `income`

#### Scenario: Paying a credit account bill from a liquid wallet
- **GIVEN** the owner has an active credit account `SPayLater` and liquid wallet `ShopeePay` with sufficient balance
- **WHEN** the owner submits `"bayar spaylater 4,4jt dari shopeepay"`
- **THEN** the backend SHALL record a Rp 4.400.000 bilateral movement `ShopeePay -> SPayLater`
- **AND** it SHALL NOT record an ordinary expense

#### Scenario: Paying a credit bill without naming the funding source asks for a liquid account
- **GIVEN** the owner has an active credit account `SPayLater` and no funding source is named in the text
- **WHEN** the owner submits `"bayar tagihan spaylater 500rb"`
- **THEN** the backend SHALL return `needs_detail` asking for the source account from active liquid accounts only
- **AND** credit accounts SHALL NOT be offered as the funding source
