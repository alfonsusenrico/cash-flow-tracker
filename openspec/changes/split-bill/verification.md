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
- Not measured: real bills, handwriting and crumpled paper.
