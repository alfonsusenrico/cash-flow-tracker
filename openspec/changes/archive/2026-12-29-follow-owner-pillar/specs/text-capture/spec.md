## ADDED Requirements

### Requirement: Corrections of Typed Entries Teach Their Phrase
When the owner corrects a typed expense or income, the system SHALL store the row's name, shop, category, pillar and offset as the owner's memory of that phrase, wherever the correction was made. The phrase's remembered account SHALL stay. Undoing a review action SHALL restore the memory it replaced. A row that is or becomes a transfer SHALL teach nothing.

#### Scenario: Corrected pillar of a phrase that names a shop
- **GIVEN** "bubur kedai awan 10rb tunai" recorded by the model with pillar want
- **WHEN** the owner changes its pillar to need and types the same text again
- **THEN** the new entry SHALL have pillar need, `classified_by = rule`, and no model call

#### Scenario: Corrected pillar after an account answer
- **GIVEN** "bubur ayam 10rb" recorded with the model's pillar want after the owner answered which account paid
- **WHEN** the owner changes its pillar to need and types "bubur ayam 12rb"
- **THEN** it SHALL be recorded on the same account with pillar need

#### Scenario: Correction made in bulk
- **WHEN** the owner sets the pillar of several typed entries at once
- **THEN** the phrase of each SHALL be remembered with that pillar

#### Scenario: Undone review action
- **GIVEN** a review action that corrected a typed entry
- **WHEN** the owner undoes the action
- **THEN** the phrase's memory SHALL be what it was before

#### Scenario: Another account
- **WHEN** one owner corrects a phrase that another owner also uses
- **THEN** the other owner's memory SHALL NOT change

### Requirement: Pillars Learned by Item
When the model classifies a typed expense, its pillar SHALL come from the latest 10 recorded captures of the same item group and category, an owner's decision counting twice, when (agreeing + 1) / (total + 2) is at least 0.75 and at least one agreeing entry is the owner's decision. Otherwise the model's pillar SHALL be used. An owner's answer and the phrase's own memory SHALL come first.

#### Scenario: Agreeing corrections carry over
- **GIVEN** "bubur ayam" and "bubur ikan" recorded as want and both corrected to need
- **WHEN** the owner types "bubur telur 10rb tunai" and the model answers want in the same category
- **THEN** it SHALL be recorded with pillar need

#### Scenario: One exception does not flip an item
- **GIVEN** six "parkir" entries left at need and one corrected to want
- **WHEN** a new parking phrase is typed and the model answers need
- **THEN** it SHALL be recorded with pillar need

#### Scenario: The model does not confirm itself
- **GIVEN** three "bubur" entries recorded as want and never corrected
- **WHEN** a new "bubur" phrase is typed and the model answers need
- **THEN** it SHALL be recorded with pillar need

#### Scenario: Another category
- **GIVEN** "kopi" entries in "Makanan & Minuman" corrected to need
- **WHEN** the model files a new "kopi" phrase in "Jajan & Nongkrong" with pillar want
- **THEN** it SHALL be recorded with pillar want

#### Scenario: Whole category changed
- **WHEN** only the category's own pillar was changed
- **THEN** its entries SHALL NOT count as the owner's decisions about an item

### Requirement: Past Corrections Teach Phrases Once
An upgrade SHALL store the latest correction already made to each typed phrase as the owner's memory of it, without changing any transaction. It SHALL skip transfers, deleted rows, undone captures and phrases whose category the owner answered later.

#### Scenario: Correction made before the upgrade
- **GIVEN** a typed entry recorded as want and corrected to need before the upgrade
- **WHEN** the upgrade has run and the same phrase is typed
- **THEN** it SHALL be recorded with pillar need

#### Scenario: Upgrade run twice
- **WHEN** the upgrade's statement runs again
- **THEN** no memory and no transaction SHALL change
