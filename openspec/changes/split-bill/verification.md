# Verification: Split a Bill From a Photo and Send It on WhatsApp

## Reading made-up bills (2.3)
`backend/evaluation/bill_reading_benchmark.py` draws invented receipts and compares the reply with what was printed. The new code ran in memory in the production API container on 2026-12-29, as approved: 20 calls, no owner data, nothing stored. Model `gpt-6-luna`, reasoning effort `none`.

| Run | Exact | Not exact |
| --- | --- | --- |
| 11 cases, first prompt | 9 | "Es Teh 3" read as quantity 1. A discount under one item read as a bill discount. Totals right in both. |
| 9 cases, final prompt | 8 | An app fee of Rp 4.000 labelled service instead of other. Items, amounts and total right. |

- With the final prompt, all 9 cases have the right items and total, and the hidden instruction was not followed.
- The 40-item bill over two photos and the picture that is no bill were read right with the first prompt only. The approved calls were used up.
- Each read took 1.3 to 5.5 seconds and 1,500 to 4,500 input tokens.
- A second check the owner approved on 2026-12-29 made 3 of at most 6 calls: a receipt photo from the owner, read twice, and `name_below_price_no_fees`. Both print the name below the price and have no fee. All 3 were exact, with every name on its own price, no charge added, and the cash and change left out. Each took 3.6 to 4.2 seconds.
- Not measured: more real bills, handwriting and crumpled paper.

## Automated checks (6.1)
Run on 2026-12-29 on the working tree committed with this record.

| Check | Result |
| --- | --- |
| Backend tests, PostgreSQL 16 with `V1` to `V63` | 2,926 passed (the last one added after the full run and run with its file) |
| Frontend tests | 1,287 passed, 26 of them for this page |
| Type-check, lint, production build | Passed |
| `openspec validate --all --strict` | 90 passed |
| Backup and restore round trip | 33 checks passed |

## Browser (3.3, 4.2)
Headless Chromium against the real API on loopback, with invented people and a stand-in for the model that answers after 2.5 seconds.

- 390 px light and dark, 1440 px light and dark, Indonesian and English, and 320 px for reflow. No sideways scrolling and no console error.
- From choosing the photo to a message ready to open, with two people typed during the reading: 2.9 seconds.
- axe (WCAG 2.0 to 2.2 A and AA) on the empty list, list, bill, difference, sending and the three dialogs: one finding, a button half under the sticky top bar at that scroll position. The button itself is 28 px high.
- Keyboard only: a bill typed, an item given to one person, a dialog opened and closed with focus back on its row. No control was skipped.
- The addresses are `https://wa.me/?text=…` for a group and `https://wa.me/<number>?text=…` for one person. The click was stopped, so WhatsApp was not contacted.

## Not checked
- WhatsApp opening on a real phone, and the camera on a real phone.
- A screen reader.
- The page with the real model: the approved calls were for the reading check only.
