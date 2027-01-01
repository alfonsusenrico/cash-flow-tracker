# Tasks

## 1. Naming
- [x] 1.1 Use `movement_name` when a move is recorded without a name. Evidence: `test_an_unnamed_move_is_named_by_its_destination`, `test_a_move_into_a_bank_is_named_by_the_pocket_that_received_it`.
- [x] 1.2 Follow a changed destination and keep typed names. Evidence: the three edit tests in `test_movement_names.py`.
- [x] 1.3 Name earlier unnamed moves with `V64`. Evidence: `test_the_migration_names_only_old_unnamed_moves_once`.
- [x] 1.4 Remove `notes.movement_default`. Evidence: catalogue and golden text tests.

Expected Result: no new or old move is named "Internal Movement".

## 2. Verification and delivery
- [x] 2.1 Run the full backend and frontend checks. Evidence: `verification.md`.
- [x] 2.2 After the owner accepts: archive, push and open the merge request. Evidence: accepted on 2027-01-01 ("accept the move names, push it").
