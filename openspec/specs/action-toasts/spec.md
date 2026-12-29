# action-toasts Specification

## Purpose
Keep the result of an action, and its undo, visible and reachable wherever the owner is working, including while a dialog is open.

## Requirements

### Requirement: Toast Is Usable While a Dialog Is Open
For every caller, a toast SHALL be visible, exposed to assistive technology and operable by touch and keyboard while one or more modal dialogs are open. It SHALL belong to the topmost open dialog and be reachable inside that dialog's Tab order.

#### Scenario: Undo over the phone's item sheet
- **GIVEN** Tinjau at 390 px with an item open in its sheet
- **WHEN** the owner answers it and taps "Urungkan" in the toast
- **THEN** the answer SHALL be undone and the sheet SHALL stay open

#### Scenario: Undo by keyboard
- **GIVEN** a toast with "Urungkan" over an open dialog
- **WHEN** the owner tabs past the dialog's last control and presses Enter
- **THEN** the undo SHALL run

#### Scenario: Nested dialogs
- **GIVEN** a toast over an open dialog
- **WHEN** a second dialog opens above the first, and later closes
- **THEN** the toast SHALL be operable in the second dialog, then in the first

### Requirement: Closing a Dialog Keeps the Undo
Opening, closing or removing a dialog SHALL NOT dismiss a toast, restart its time or drop its action. A pause caused by pointer or focus SHALL end when the toast moves, so it still leaves on time.

#### Scenario: Dialog closed while the toast is up
- **GIVEN** a toast with "Urungkan" that has been up for 3 seconds in a dialog
- **WHEN** the dialog closes
- **THEN** "Urungkan" SHALL work on the page for the remaining 3.5 seconds

#### Scenario: Focus was on the action
- **GIVEN** focus on "Urungkan" inside a dialog
- **WHEN** the owner closes the dialog with Escape
- **THEN** the toast SHALL stay for its remaining time and then leave

### Requirement: Toast Is Announced Once
Each toast SHALL be announced through one polite live region. Moving a toast that has already been announced SHALL NOT announce it again, and a toast shown as its dialog closes SHALL still be announced.

#### Scenario: Moved toast
- **GIVEN** a toast announced in a dialog
- **WHEN** the dialog closes
- **THEN** the region SHALL be silent for that toast and polite again for the next one

### Requirement: Toast Stays Clear of Actions
With a dialog open, a toast SHALL NOT cover the dialog's footer, and SHALL avoid its other visible controls wherever a free band exists. Without a dialog it SHALL sit above the phone navigation. Its entrance SHALL be skipped when reduced motion is requested.

#### Scenario: Dialog with a footer on a phone
- **WHEN** a toast appears over a bottom sheet with footer actions at 390 px
- **THEN** no footer action SHALL be covered

#### Scenario: No dialog on a phone
- **WHEN** a toast appears at 390 px without a dialog
- **THEN** it SHALL sit above the phone navigation

#### Scenario: Reduced motion
- **GIVEN** the system asks for reduced motion
- **WHEN** a toast appears or moves
- **THEN** it SHALL do so without animation
