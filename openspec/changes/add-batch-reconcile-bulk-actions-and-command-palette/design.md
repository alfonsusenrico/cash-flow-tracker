# Design: Batch Reconciliation, Tile Quick Menu, Bulk Actions, and Command Palette

## Context

This change implements four owner-approved web productivity upgrades in one cohesive batch while preserving every existing ledger, balance, copy-register, and accessibility invariant:

1. Batch pocket balance reconciliation (`#4`)
2. Account-tile "…" quick menu (`#7`)
3. Bulk transaction actions on Transaksi (`#5`)
4. Global `⌘K` Command Palette (`#6`)

## Decisions

### D1. Atomic Batch Reconciliation (`POST /api/accounts/batch-reconcile`)
- Request body (`ConfigDict(extra="forbid")`): `items` (1..50 items with unique `account_id`, integer `actual_balance` in `[0, 10^15]`, optional `notes` up to 500 chars), optional shared `notes` up to 500 chars, and `record_match: bool = True`.
- Locking and validation happen in one database transaction before any writes:
  - Lock all unique account IDs in deterministic sorted UUID order via `lock_owned_accounts` (returns `404 account_not_found` if any account is missing, archived, or owned by another user).
  - Query active children for all locked accounts in one statement; reject any parent with active pockets with `409 account_has_pockets`.
  - Reject credit accounts (`409 credit_account_not_allowed`) and amount-tracked investment products (`409 amount_valuation_required`).
- Writes for each item:
  - Compute `diff = actual_balance - get_locked_ledger_balance(cur, user_id, aid)`.
  - When `diff != 0`, insert one `Penyesuaian Saldo` adjustment transaction (`ensure_adjustment_category`, `system_provenance("reconcile")`) using item note, shared note, or the default localized reconciliation note.
  - Always clear `reconciliation_required`, `reconciliation_reason`, and `reconciliation_event_id`.
  - When `record_match` is true and the account is liquid, insert a matched point in `account_balance_matches` at `actual_balance`.
- **Rejected alternative:** Firing N parallel single-account `POST /accounts/{id}/reconcile` requests from the browser. Rejected because partial failures leave half-reconciled pockets and duplicate client retry logic.

### D2. Account-Tile "…" Quick Menu Without Nested Controls
- Non-reorder, non-`ownBalance` tiles render `<div className="tile is-card">` containing the full-tile `<button className="tl-open">` overlay, visual body, optional flag action, and a sibling `<MenuButton className="tl-menu ws-icon-btn">` placed at `z-index: 2` in the top-right slot.
- Zero `<button>` elements are nested inside another `<button>`.
- Entries adapt to the account kind:
  - Liquid account/pocket: `Cocokkan saldo` (opens `BalanceCheckDialog`), `Sesuaikan saldo` (opens `ReconciliationDialog`), `Pindah saldo dari sini` (opens canonical Quick Capture via `openMovementCapture({ sourceAccountId })`), `Lihat transaksi` (`/ledger?account=<id>`).
  - Credit account: `Bayar tagihan` (opens canonical Quick Capture with `targetAccountId` and next-due `left_to_pay`), `Lihat transaksi`.
  - Investment product: `Perbarui nilai` (`ValuationDialog`), `Sesuaikan saldo` (when unit-tracked), `Lihat transaksi`.
- Hidden during `Atur urutan` reorder mode so drag/keyboard reorder stays uncluttered.
- Below 768 px, `.tl-menu` enforces a minimum `44 × 44 px` touch target.

### D3. Atomic Bulk Transaction Endpoint (`POST /api/transactions/bulk`) and Dual Selection Modes
- Backend (`backend/app/services/transaction_bulk.py`):
  - Accepts 1..200 unique `transaction_ids` and `action` in `{"set_category", "add_tags", "remove_tags", "mark_reviewed"}` with `extra="forbid"` and strict per-action field validation.
  - Acquires `pg_advisory_xact_lock(hashtextextended(f"notification:{user_id}", 0))` and locks all rows in sorted UUID order via `locked_rows` (`404 transactions_not_found` on missing/foreign IDs).
  - `set_category` reuses `review.recategorise` and `ActionRecorder("review_recategorise")`, enforcing movement-leg rejection (`409 movement_leg_not_editable`), active category kind matching, pillar rules, provenance updates, and undo token generation.
  - `mark_reviewed` reuses `review.mark_reviewed` and `ActionRecorder("review_accept")` with undo token generation.
  - `add_tags` rejects movement legs (`409 movement_leg_not_editable`), resolves active `tag_ids` and upserts `new_tags` via `resolve_tag_set`, validates `len(attached | to_add) <= TAG_LIMIT` across EVERY selected row before inserting any link (rolling back on violation with `422 tag_limit`).
  - `remove_tags` rejects movement legs (`409 movement_leg_not_editable`), verifies tag ownership via `lock_tags` (allowing removal of owned archived tags), and deletes matching rows from `transaction_tags`.
- Frontend (`ledger/page.tsx`, `BulkActionBar.tsx`, `BulkActionDialogs.tsx`):
  - Keep existing `"merge"` selection mode (`Gabungkan dua transaksi` -> `MergeBar`, capped at 2 unlinked rows) unchanged so existing merge workflows and phone hold behavior keep working cleanly.
  - Add `"bulk"` selection mode entered via a `"Pilih"` button in `LedgerToolbar` or `"Pilih banyak transaksi"` in `"…"` menu. Supports up to 200 rows, `"Pilih semua terlihat"`, `"Ubah kategori"`, `"Tambah tag"`, `"Hapus tag"`, `"Tandai sudah dicek"`, plus a 2-row `"Gabungkan jadi pindah saldo"` shortcut when exactly two unlinked rows are picked.

### D4. Keyboard-First `⌘K` Command Palette (`CommandPalette.tsx`)
- `TopBar` renders the 320 px search bar as a `<button type="button" aria-haspopup="dialog" aria-keyshortcuts="Meta+K Control+K">` that opens `CommandPalette`.
- `useShortcut("mod+k", openCommandPalette)` opens `CommandPalette` from any signed-in page (including while typing in a field or when single-key shortcuts are disabled).
- `MoreSheet` on phones also includes a `"Perintah cepat"` entry while `PhoneHeader`'s search icon keeps opening `/ledger?fokus=cari`.
- `CommandPalette` renders a `ShellDialog` (560 px desktop / bottom sheet phone) with an ARIA `combobox` + grouped `listbox` (`aria-activedescendant`) indexing:
  1. Quick actions (`Catat transaksi`, `Pindah saldo`, `Sesuaikan banyak saldo`, `Sembunyikan/Tampilkan saldo`, theme choices, `Bantuan & pintasan`).
  2. Workspace pages (`Beranda`, `Tinjau`, `Transaksi`, `Analisis`, `Laporan`, `Rekening & Kantong`, `Target & Tagihan`, `Pengaturan`).
  3. Active accounts & pockets (from TanStack Query cache, enabled only while open), jumping to `/accounts?akun=<id>`.
  4. Active tags (from TanStack Query cache, enabled only while open), jumping to `/ledger?tag=<id>`.
  5. Fallback search item `"Cari “{query}” di Transaksi"` navigating to `/ledger?q=<encoded>`.

### D5. Copy Register and Translation Guardrails
- Zero literal copy in translated frontend components; all labels live in `en.json` and `id.json` under dedicated namespaces (`accounts.batchReconcile`, `accounts.tileMenu`, `transactions.bulk`, `commandPalette`).
- English catalogue strictly avoids banned words (`reconcil*`, `ledger`, `outflow`, `inflow`, `you`/`your`, `expense`/`spent`). Use plain terms like `"Update multiple balances"`, `"Batch balance update"`, `"Match balances"`, and `"Spending"`.
- Zero new backend `ErrorCode` entries are added, preserving 4-catalogue parity without merge friction.

## Risks and Mitigations
- **Tile DOM queries in existing tests:** Converting tiles to `<div className="tile is-card">` with `<button className="tl-open">` breaks `.closest("button")` assumptions on two test lines in `accounts/page.test.tsx`. Mitigation: update those two lines to query by accessible button role/ID and verify every existing tile test and `axe` assertion passes.
- **TopBar search tests:** Replacing the top-bar `<input type="search">` with a palette trigger updates `TopBar` and `HelpDialog` tests in `workspace.test.tsx` and `shortcuts.test.tsx`. Mitigation: align those specs in `executive-sidebar-layout` and update the tests to verify the new Command Palette flows including searching `"warung"` to `/ledger?q=warung`.
