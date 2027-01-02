# Ask for the purchase behind money set aside

Approved by the owner on 2027-01-02.

## Why
A paylater purchase sends no notification, so every one is typed by hand. The owner does leave a trace the phone already captures: right after buying, they move the same amount into the pocket that will pay the bill. The app knows the amount, the time and the credit account, and still waits for the owner to type them.

## Expected Outcome
After money moves into the set-aside pocket, the app asks "Belanja apa?" with the amount filled in and likely answers as buttons. One tap or a few words record the purchase on the credit account. A purchase that is already typed is recognised and nothing is asked.

## What Changes
- A credit account gets the setting "Uang untuk membayar disisihkan di", which names one pocket. Without it nothing changes.
- A captured move into that pocket opens a purchase question, unless purchases already typed explain the amount.
- The question offers up to three earlier purchases as buttons, free text read the way Catat reads it, and "Bukan belanja".
- Typing the purchase in Catat closes the question by itself.
- A move that covers several purchases is answered one purchase at a time until nothing is left.
- The question appears in Tinjau and in the web's open questions. The phone part is the companion change `answer-set-aside-purchases`.

## Non-goals
- Recording a purchase without the owner's answer.
- Asking about moves typed by hand, because the owner is already at the form.
- Reading screenshots or the paylater app, interest, and bill payments out of the pocket.

## Capabilities
Modified: `credit-accounts`. No project capability is added. `money`, `database`, `llm` and `api-consumers` standards apply.

## Impact
One migration (the next free version): a nullable column on `accounts` and two tables. Files: credit accounts, notification processing, capture, review and undo services, the account form, Tinjau and the open questions, messages in both languages. Merging to `main` deploys to production; nothing there is changed by hand.
