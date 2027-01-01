# Design

1. **`AmountInput` owns the unfinished text.** The field shows what the owner typed while it is unfinished ("1,5j") and gives the form only a grouped whole amount, or nothing while the text is unclear. Forms keep their parsing. Rejected: teaching every form's parser about decimals and units, which is how today's mistakes came about.
2. **Reading rules** live in `lib/amountText.ts`, pure and tested for both regions.
   - A unit multiplies: "1,5jt" and "1.5jt" are 1.500.000.
   - With both separators, the last one marks cents. Cents are dropped, as stored amounts are whole rupiah.
   - One separator followed by three digits groups thousands, whichever it is, so "25,000" is 25.000.
   - A fraction of an amount under 1.000 without a unit ("1,5") is unclear, and so are leftover letters.
   - Editing grouped digits stays as today: removing a digit from "1.500" gives "150".
3. **An unclear amount blocks the submit in one place.** The field listens to its form's submit in the capture phase, shows its own message and stops the event before React sees it. Rejected: a validity flag every form must remember to check.
4. **Changed fields are compared, not counted.** `ShellDialog` notes a control's value when it takes focus and, on closing, asks only if a control still on the page differs. A form that saved and went away, or a value typed and restored, does not ask. Search fields and dialogs marked `discardable` never ask.
5. **The question replaces the footer** inside the same dialog, so focus stays trapped and no second modal opens.
6. **Mutations run with `networkMode: "always"`**, so a lost connection rejects the request instead of pausing it. Creating forms already send one retry identifier per submission, so saving again after an uncertain failure records once. A failed request reads "Tidak tersambung…" in the interface language.
7. **The debt payment dialog has two views.** Recorded expenses come first when there are any, and "Catat pembayaran baru" opens the manual form. Without any, the manual form opens directly.

## Settled while building
- The account windows and "Anggaran bulanan" stay open until their save answers, as the investment windows already do. Every other form can be closed during a save and announces the result.
- A form that stays open after saving, such as an edited plan, gives the dialog a save point, so its saved values are not asked about.
- Choosing another plan, or "Tambah rencana", asks first when the open plan has unsaved changes.
- "1,5" followed by Enter says why nothing happens where the save button waits for an amount.

## Risks
- Forms that clear themselves while staying open could ask once too often. That costs one tap and loses nothing.
- A dialog's buttons and chips are not tracked as typed input.

## Rollback
Revert the merge. Nothing is stored differently.
