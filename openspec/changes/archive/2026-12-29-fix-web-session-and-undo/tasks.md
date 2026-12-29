# Tasks: Session Continuity and Toasts Over Dialogs

## Phase 1: Session check
- [x] 1.1 Add failing regression tests for a failed background check, a failed first load, a latched 401 and an account change.
  - Evidence: the new `AppLayout` tests fail on the base revision for the described reason.
- [x] 1.2 Add the session hook, the first-load message, the notice and their strings, and use them in `AppLayout`.
  - Evidence: the tests from 1.1 pass.
- [x] 1.3 Limit the shared-query alerts in the profile and budget settings to a load that never succeeded.
  - Evidence: a settings test with loaded data and a later failure.
- Expected Result: only a 401 or another account removes a loaded page.

## Phase 2: Toast over dialogs
- [x] 2.1 Reproduce the inert toast in a real browser at 390 px.
  - Evidence: the hit target, focus and accessibility tree recorded in `verification.md`.
- [x] 2.2 Add failing regression tests for dialogs, nesting, closing, unmounting, announcement and placement.
  - Evidence: the new `overlays` tests fail on the base revision for the described reason.
- [x] 2.3 Track open dialogs in `layers.ts` and move and place the toast's host in `overlays.tsx`.
  - Evidence: the tests from 2.2 pass and no caller changes.
- Expected Result: every toast is usable whichever dialogs are open.

## Phase 3: Verification
- [x] 3.1 Run type-check, lint, unit tests, build, `openspec validate --all --strict` and `git diff --check`.
  - Evidence: counts in `verification.md`.
- [x] 3.2 Check both flows in Brave at 390 and 1440 px, light and dark, with axe-core against the base revision.
  - Evidence: results in `verification.md`.
- [x] 3.3 Owner acceptance, then archive.
  - Evidence: the owner's acceptance, recorded with its date.
