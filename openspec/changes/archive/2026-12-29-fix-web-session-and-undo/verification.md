# Verification Record: `fix-web-session-and-undo`

- **Date:** 2026-12-29
- **Branch and base:** `fix/web-session-and-undo` from `origin/main` (`54800f3f`)
- **Code tested:** commits `3b0fb79d` (toast) and `7e2785bb` (session)
- **Environment:** macOS, Node 26.9.0 (CI uses 22), Brave in headless mode with a temporary profile. The production build ran behind a loopback proxy outside the repository that mocks `/api` with synthetic data. No real account was used.

## Reproduced on the base revision
- **Session:** on `/settings/profil`, a 502 or a dropped connection on the focus check removed `<main>` and left 0 characters of text. A first load that failed was blank.
- **Toast:** at 390 px with Tinjau's item sheet open, the element at "Undo" was the dialog, the button refused focus, neither the text nor the button was in the accessibility tree, and a tap there closed the sheet and sent 0 undo requests.
- **Regression tests before the fix:** 6 of 8 session tests, 9 of 12 toast tests (4 of them because the placement function did not exist) and 1 of 2 profile tests failed. The rest cover behaviour that already held.

## Automated checks
| Check | Result |
| --- | --- |
| `npm run type-check` | pass |
| `npm run lint` | pass |
| `npm test` | 105 files, 1237 tests passed, 22 of them new |
| `npm run build` | pass |
| `openspec validate --all --strict` | 87 passed, 0 failed |
| `git diff --check` | pass |

Two earlier full test runs had 6 and 2 failures while the machine was at a load of 90 to 200 from other work. They were timeouts and short waits, in different tests each time except `src/app/layout.test.tsx`, which also exceeded its 5-second limit on an exported copy of the base revision. The clean run above is on the committed code.

## Browser checks at 390 and 1440 px, light and dark
- **Toast, 47 checks passed:** hittable and exposed once, undo by touch, mouse and keyboard, moved into a nested dialog and back, kept after the sheet closed, clear of controls, footer and phone navigation, no jump during the dialog's entrance, leaves on time, no console errors, and no animation under reduced motion.
- **Toast on short screens (390 x 480 and 1440 x 460), 3 checks passed:** the footer stays clear. With no free band in a dense dialog, the toast covered up to three pillar choices in the body for its 6.5 seconds.
- **Session, 33 checks passed:** draft and focus kept, no layout shift, notice clear of the navigation and gone by itself, 401 to sign-in with `next`, first load recovered by the button and by itself in the same document, another account reloaded with nothing of the first left, and a toast above the notice.
- **axe-core:** 0 violations in 16 runs over the review page with a toast, a nested dialog, the notice and the first-load message. The base also had 0 in 12 runs.

## Not verified
- No screen reader was used. "Announced once" rests on the live region's attributes and the browser's accessibility tree.
- No Safari or Firefox, no physical phone, and no safe-area insets or on-screen keyboard.
- The browser's offline state is covered by a unit test only.
- Owner acceptance is pending, so the change stays active.
