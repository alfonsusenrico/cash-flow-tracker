## ADDED Requirements

### Requirement: Direct Notification-Bar Source-Pocket Actions
When a `source_pocket` confirmation payload includes up to two valid `quick_options`, `SourcePocketConfirmationNotifier` SHALL expose each option as a direct 1-tap notification action (requiring device unlock on API 31+) alongside `"Pilih lain"` to open the full pocket list in the app. Activating a quick-option action SHALL enqueue the answer durably via `SourcePocketReplies` and SHALL refuse execution while the device is locked.

#### Scenario: Notification offers up to two quick options plus Pilih lain
- **WHEN** a valid `source_pocket` confirmation carries `quick_options` `[Dana Darurat, Kantong Utama]`
- **THEN** the notification SHALL include direct action buttons for `Dana Darurat` and `Kantong Utama` plus `"Pilih lain"`
- **AND** tapping `Dana Darurat` while unlocked SHALL enqueue a durable `source_pocket` reply for that exact `eventId`, `questionId`, and `accountId`

#### Scenario: Locked device refuses quick-option answer and keeps prompt answerable
- **WHEN** a `SourcePocketAnswerReceiver` broadcast arrives while `KeyguardManager.isDeviceLocked` is true
- **THEN** no reply SHALL be stored or sent
- **AND** the notification SHALL remain answerable once unlocked

#### Scenario: Server without quick options falls back to Pilih sumber dana
- **WHEN** a valid `source_pocket` confirmation omits `quick_options` or provides an empty list
- **THEN** the notification SHALL present the existing `"Pilih sumber dana"` action that opens the app chooser
