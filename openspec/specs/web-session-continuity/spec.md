# web-session-continuity Specification

## Purpose
Keep the open page and its unsaved input when the session check fails for a temporary reason, and end the session only when the server says it has ended or the account changed.

## Requirements

### Requirement: Loaded Page Survives a Failed Session Check
Once a user has loaded, a session check that fails with anything other than 401 SHALL keep the page, its open dialogs and unsaved input mounted. The web SHALL check again every 10 seconds while the tab is visible and the last check failed.

#### Scenario: Gateway error during a deploy
- **GIVEN** a loaded page with unsaved text in a form
- **WHEN** the window regains focus and `/auth/me` answers 502
- **THEN** the page and the text SHALL stay as they were

#### Scenario: Settings that share the session query
- **GIVEN** the profile settings with their saved values shown
- **WHEN** a later session check fails with 502
- **THEN** the form SHALL keep its values and SHALL NOT say that the profile could not be loaded

### Requirement: Quiet Connection Notice
While the session check is failing on a loaded page, the web SHALL show one short polite notice that ignores the pointer, takes no focus, moves no content and stays clear of the phone navigation. It SHALL disappear by itself after the next successful check.

#### Scenario: Notice clears by itself
- **GIVEN** the notice is shown after a dropped connection
- **WHEN** a later check succeeds
- **THEN** the notice SHALL disappear without an action, and focus SHALL be where it was

#### Scenario: Toast during an outage
- **GIVEN** the notice is shown
- **WHEN** a toast appears
- **THEN** the two SHALL NOT overlap

### Requirement: First Load Recovers Without a Reload
When no user has loaded and the session check fails with anything other than 401, the web SHALL show a short message with a retry button instead of an empty page. The message SHALL stay while a retry runs, and a successful check SHALL open the requested page without a document reload.

#### Scenario: Retry after a gateway error
- **GIVEN** a first load whose session check answered 502
- **WHEN** the server recovers and the owner presses "Coba lagi"
- **THEN** the requested page SHALL open in the same document

#### Scenario: Recovery without an action
- **GIVEN** the message is shown
- **WHEN** the server recovers
- **THEN** the requested page SHALL open within the next automatic check

### Requirement: Ended Session and Account Change Hide Cached Data
A session check that answers 401 SHALL remove the page and go to sign-in with the current address as `next`, and no later result in that document SHALL show the page again. A check that answers with another account SHALL remove the page and reload the document before any page content is shown.

#### Scenario: Session ended
- **WHEN** the session check of a loaded page answers 401
- **THEN** the page SHALL be removed and the browser SHALL go to `/auth/login` with `next` set

#### Scenario: Connection drops during the redirect
- **GIVEN** a session check that answered 401
- **WHEN** the next check fails with a network error
- **THEN** the page SHALL stay removed

#### Scenario: Another account signed in from another tab
- **GIVEN** a page loaded for one account
- **WHEN** the session check answers with another account
- **THEN** nothing cached for the first account SHALL be shown and the document SHALL reload
