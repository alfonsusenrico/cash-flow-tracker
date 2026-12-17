# Verification Record: `upgrade-source-first-capture-and-credit-bills`

- **Date:** `2026-12-17`
- **Branch / Base Revision:** `feat/source-first-capture-and-credit-bills` from `origin/main` (`8ea087ee`)
- **Environment:** Node.js `v26.9.0`, Next.js `16.2.6`, Vitest `3.2.4` + `vitest-axe`, `axe-core` (WCAG `wcag2a`, `wcag2aa`, `wcag21a`, `wcag21aa`, `wcag22aa`), headless Brave Chromium launched on macOS (`darwin`) with `--use-mock-keychain` against built `next start` + synthetic loopback API fixtures.

## Automated Checks (Code & Build)
1. **TypeScript (`npm run type-check`):**
   - **Result:** PASS — `next typegen && tsc --noEmit`, `0` errors.
2. **ESLint (`npm run lint`):**
   - **Result:** PASS — `0` errors, `0` warnings.
3. **Full Frontend Vitest Suite (`npm test`):**
   - **Result:** PASS — `103 test files passed (103), 1209 tests passed (1209), 0 failed, 0 skipped` (`16.39s`).
   - Includes `src/lib/accountBalance.test.ts` (`8/8`), `src/components/capture/ManualView.test.tsx` (`57/57`, with `vitest-axe`), `src/components/transactions/MovementEditDialog.test.tsx` (`7/7`, with `vitest-axe`), `src/components/transactions/TransactionEditDialog.test.tsx` (`21/21`, with `vitest-axe`), `src/app/goals/page.test.tsx` (`27/27`, with `vitest-axe`), and `src/copyRegister.test.ts` (`13/13`, zero literal UI strings and zero copy-register offenders).
4. **Production Build (`npm run build`):**
   - **Result:** PASS — compiled in `3.8s`, TypeScript pass in `5.4s`, `22/22` routes built cleanly.
5. **Catalogue Parity (`en.json` vs `id.json`), OpenSpec, & Diff Hygiene:**
   - Full `en.json` / `id.json` flat key parity: PASS (`2953` keys each, `0` diffs).
   - `openspec validate --all --strict`: PASS (`87 passed, 0 failed`).
   - `git diff --check`: PASS.

## Headless Browser & Accessibility Verification
Executed real headless Chromium (`--use-mock-keychain`) via CDP against the built Next.js app (`next start`) serving synthetic loopback fixtures (`0` console errors, `0` uncaught exceptions):

| Surface | Themes | Widths | Observed Checks | `axe-core` WCAG 2.2 AA |
| --- | --- | --- | --- | --- |
| `/goals` (`Target & Tagihan`) | `light`, `dark` | `1440`, `390`, `320` | 1-click sibling `Bayar` button (`44 px` height on `390`/`320` phone, `28 px` on desktop), zero nested buttons, zero horizontal overflow | `0` violations across all 6 cells |
| `Catat transaksi` — Credit-bill `Perpindahan` (launched from `/goals` `Bayar`) | `light`, `dark` | `1440`, `390`, `320` | Source selector above `Nominal (IDR)`, smart default `bayar-kredit` (skipping `Cash Rp 0` and `GoPay Rp 40.000`), `Bayar bulan ini` + `Bayar semua utang` chips (`44 px` height on phone), `Bayar tagihan` submit label, zero dialog overflow | `0` violations across all 6 cells |
| `Catat transaksi` — Liquid `Pengeluaran` over-balance | `light`, `dark` | `1440`, `390`, `320` | Source selector above `Nominal (IDR)`, smart default `gopay` (skipping `Cash Rp 0`), typed `150.000` retained, `role="alert"` inline shortfall shown, submit disabled, `+500k` disabled, `Semua` chip shown | `0` violations across all 6 cells |
| `Catat transaksi` — 200% text resize (`html` `32 px`) | `light`, `dark` | `1440` | Zero dialog or page horizontal overflow (`scrollWidth <= clientWidth + 2`) | `0` violations across both themes |
| `/ledger` — `TransactionEditDialog` over-balance (`alreadyTaken` parity) | `light`, `dark` | `1440` | Account above/beside amount, alert evaluates against `40k + 35k = Rp 75.000`, `Simpan` disabled | `0` violations across both themes |
| `/ledger` — `MovementEditDialog` over-balance (`alreadyTaken` parity) | `light`, `dark` | `1440` | Source above amount, alert evaluates against `300k + 150k = Rp 450.000`, `Simpan` disabled | `0` violations across both themes |

## Scope Boundary & Not Run
- **Assistive-technology (screen reader) pass:** Not run manually with VoiceOver/NVDA; automated `axe-core` + `vitest-axe` + ARIA description/focus checks passed, so this is a verified automated/browser check rather than a full manual AT conformance audit.
- **Backend `pytest` suite:** Not run in this branch because no backend files or migrations changed.
- **Production deployment:** Out of scope until owner accepts, merges, and triggers deployment.
