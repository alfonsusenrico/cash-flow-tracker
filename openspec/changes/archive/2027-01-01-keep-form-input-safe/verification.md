# Verification

Tested on 2027-01-01 on branch `fix/safer-forms`, based on `a701e796`. The browser checks ran before the rebase, which changed no file of this change. Synthetic data only, local services on loopback.

## Automated checks
| Check | Result |
| --- | --- |
| `npx vitest run` | 1,345 passed |
| `npm run type-check`, `npm run lint` | passed |
| `npm run build` | passed |
| `openspec validate keep-form-input-safe --strict` | valid |
| `openspec validate --all` after archiving | 90 passed. With `--strict`, two requirements, "Plans Dialog" and "Goal and Debt Dialogs", exceed 500 characters: follow-up |
| Backend tests, PostgreSQL 16 with V1 to V64 | 2,935 passed. They also compare the web texts for error codes with the server's |

## Browser, Chromium at 390 and 1440 px
| Case | Result |
| --- | --- |
| Paste "25.000,00"; type "1,5jt" | the form holds 25.000; the field reads 1.500.000 |
| "1,5" | the amount is refused with an example under the field |
| Esc, a second Esc, a tap outside | asks once, returns to the last field, asks again; the name is kept |
| A press inside that ends outside | the form stays open without a question |
| Save without a connection | message after 0.2 s, values kept, nothing sent after reconnecting; one record after saving again |
| Close during a slow save, open Catat again | "Catatan yang tadi ditutup sudah tersimpan.", the second form and its text stay |
| Account list | "BCA (Default: Utama)" shows the pocket's balance, the heading the account's total |
| Debt payment | recorded expenses with dates first; the new payment only in its own view; no horizontal overflow |
| Plans at 390 px | the form replaces the list; "Kembali ke daftar" asks when something was typed |
| Empty plan and empty goal | the problem shows under the name, which takes focus |

## Not verified
- Safari, a real phone and a screen reader.
- A drop of the connection while a receipt is being uploaded.
