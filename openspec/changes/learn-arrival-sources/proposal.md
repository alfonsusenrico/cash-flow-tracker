# Learn where arriving money comes from

Approved by the owner on 2027-01-02.

## Why
Some of the owner's own transfers are reported only by the receiving app: cash put into the bank at a machine, and a transfer from a bank pocket to a wallet. The app records the arrival, and the owner adds the other side by hand every time, usually with the same account as before. Payments already learn their pocket from the owner's choices. Arrivals do not.

## Expected Outcome
A cash deposit that has always come from Cash completes itself and says so. A transfer whose source varies asks one question with the likely pockets as buttons. Both work on the phone version installed today.

## What Changes
- The source of an arrival is learned from moves the owner completed before, with the rule already used for payment pockets.
- Strong agreement completes the move without a question, unless the source account holds too little.
- Weaker agreement asks "Dari mana uang ini?" with up to four accounts and "Bukan dari akun saya".
- Arrivals whose other side normally has its own notification keep waiting for it, as today.
- The move explains its basis, and Kebiasaan lists what was learned.

## Non-goals
Guessing a source that was never chosen, learning incoming money from other people, changing how two reports are paired, and a new phone release.

## Capabilities
Modified: `movement-pairing`, `notification-purpose-questions`, `habit-learning`. No project capability is added.

## Impact
No migration is expected: evidence is read from recorded moves. Files: notification application, pocket learning, purpose questions, movement completion, habit list, Tinjau and messages in both languages. Merging to `main` deploys to production.
