# Proposal: Keep the Page Through a Failed Session Check and Make Undo Usable Over Dialogs

> Approved by owner: 2026-12-29

## Why
1. **A failed session check empties the page.** The workspace frame returns an empty element for any `/auth/me` error, and the session is checked again each time the window regains focus. One 502 during a deploy, or a dropped connection, unmounts the page and discards an open form. A first load that fails stays blank with no way forward but a reload.
2. **The undo toast is dead while a dialog is open.** The toast renders outside the native modal `<dialog>`, so the browser makes it inert, covers it and hides it from assistive technology. Reproduced in Brave at 390 px on Tinjau: the toast after an answer sits behind the item sheet, cannot take focus, and a tap where "Urungkan" is closes the sheet instead of undoing.

## What Changes
- After a user has loaded, only a 401 or a change of account removes the page. Any other failed session check keeps the page mounted, shows a quiet notice that clears by itself, and is retried every 10 seconds while the tab is visible.
- Before a user has loaded, a failure other than 401 shows a short message with "Coba lagi" and recovers without a full reload.
- A 401 is final for the document, and a session check that answers with another account blanks the page and reloads it, so one account's cached data is never shown to another.
- The profile and budget settings share the session query. Their "could not be loaded" alert appears only when nothing has loaded.
- The toast moves into the topmost open dialog and back out when that dialog closes, keeping its remaining time and its undo. It is announced once and is placed clear of the dialog's controls.

## Non-goals
- No change to how page queries other than `/auth/me` show their own errors.
- No change to the undo endpoints, their windows, or the 6.5-second toast duration.
- No backend, database or companion change, and no new dependency.

## Capabilities

### New Capabilities
- `web-session-continuity`: what the web shows when the session check fails, ends or changes account.
- `action-toasts`: where the shared toast appears, how it is announced and how its action stays usable with dialogs open.

### Modified Capabilities
*(None)*

## Impact
- **Frontend:** `components/layout` (session hook, connection messages, `AppLayout`), `components/workspace/layers.ts`, `ShellDialog.tsx`, `overlays.tsx`, `globals.css`, the two settings forms, and new strings in both catalogues.
- **Callers:** every `showToast` caller gains the behaviour without a change.
- **Rollback:** revert the frontend commit. Nothing is persisted.
