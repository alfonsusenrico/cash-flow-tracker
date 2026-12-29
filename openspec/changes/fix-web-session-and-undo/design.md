# Design: Session Continuity and Toasts Over Dialogs

## Context
`AppLayout` reads `/auth/me` with React Query (`retry: false`, refetch on focus, stale after 15 seconds). On a failed refetch React Query keeps the last data and sets `error`; the frame looked only at `error`. Sign-in, sign-out and a 401 all leave through a full document navigation, which discards the in-memory query cache. Documents are served `no-store`, and the browser's back button was checked not to restore one after leaving.

Every dialog in the web is a `ShellDialog` opened with `showModal()` through `syncDialog`. While a modal dialog is open, everything outside its subtree is inert, whatever its z-index, and that includes other top-layer elements.

## Decisions

### D1. One hook decides the session state
`useSession` returns `loading`, `unreachable`, `ended` or `ready`, plus `connectionLost`. With a user loaded, an error other than 401 leaves the state `ready`. While the last check failed it polls every 10 seconds. React Query pauses that in a hidden tab, and pauses instead of failing when the browser reports it is offline, so a paused check counts as a lost connection too.
- **Rejected:** `retry` on the query. It delays the first answer and still ends in an error.

### D2. A 401 latches
React Query replaces a 401 with the next error, so a dropped connection during the redirect would show the cached page again. The hook keeps `ended` once it has seen a 401.

### D3. A different account reloads the document
The session cookie is shared by all tabs, so signing in as someone else in one tab changes what the others receive. When the user id differs from the first one loaded, the frame goes blank and the document reloads, which clears the cache, component state and any open form of the earlier account.
- **Rejected:** clearing the query cache in place. Component state and mounted observers would keep the earlier account's data.

### D4. The notice floats over the page, not over dialogs
On a wide screen it is a fixed line where toasts appear. On a phone it is a thin strip attached to the tab bar, because a floating line there covered the field being typed in. It ignores the pointer, and a toast shown at the same time rises above it. It stays under an open dialog: it lasts as long as the outage, so over a dialog it could hide the form it is meant to reassure about.

### D5. The toast's host element moves
The toast renders through a portal into one host element that the provider owns. `layers.ts` keeps the stack of open modal dialogs, and the host is moved into the topmost one, or to the end of `body`. Moving one element keeps React's state, so the timer and the undo survive. `ShellDialog` leaves the stack in a layout-effect cleanup, before React removes it, so an unmounted dialog cannot take the toast with it.
- **Rejected:** a top-layer popover left outside the dialog. It is painted above but stays inert.
- **Rejected:** switching the portal's container. React remounts the content, which restarts the timer.

### D6. The host is a manual popover
Inside a dialog, `position: fixed` resolves against the dialog while its entrance animation applies a transform, and the dialog clips it. The top layer avoids both. Where popovers are missing, the host still works as a fixed element.

### D7. Announced once
Moving a live region with text in it is announced as a new region. Once a toast has been up for 250 ms the host is set to `aria-live="off"` before it moves. The next toast sets it back to `polite`. A toast that appears just as its dialog closes is still polite when it arrives, so it is not lost.

### D8. Placement by geometry
With a dialog open the toast takes the lowest centred position clear of the whole dialog, else the lowest clear of the dialog's visible controls, else directly above its footer. No caller or dialog declares a position. Without a dialog the CSS position above the phone navigation applies.
- **Rejected:** placing it in the dialog's flow. The footer would move under the finger that just pressed it.

### D9. A pause ends with the move
Hover and focus pause the timer. Moving the host drops both without an event, so the pause is reset, or the toast would stay forever.

## Risks
- Announcements are asserted through the live region's attributes and the browser's accessibility tree, not a screen reader.
- A very dense dialog can leave no free band. The toast then covers body controls above the footer for up to 6.5 seconds, and the body still scrolls.
