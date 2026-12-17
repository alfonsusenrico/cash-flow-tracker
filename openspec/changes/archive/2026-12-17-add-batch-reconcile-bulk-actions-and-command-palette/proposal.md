# Proposal

## Why

Routine upkeep across pockets and transactions currently takes too many round-trips: monthly interest and manual pocket checks require opening each pocket one by one, categorizing or tagging multiple ledger rows requires editing each row individually, and navigating between accounts, tags, and quick actions requires multiple clicks. The owner approved this Batch 3 productivity pass on 2026-12-11 (resumed 2026-12-17).

## Expected Outcome

- The owner can update and optionally match balances for up to 50 eligible accounts and pockets in one atomic dialog on Rekening & Kantong.
- Non-reorder account tiles expose a sibling "…" quick menu (`Cocokkan saldo`, `Sesuaikan saldo`, `Pindah saldo dari sini` via canonical Quick Capture, `Lihat transaksi`, or kind-appropriate equivalents) without nested interactive controls.
- Transaksi offers bulk selection for up to 200 rows with atomic `Ubah kategori`, `Tambah tag`, `Hapus tag`, and `Tandai sudah dicek`, while keeping the existing 2-row merge flow intact.
- Pressing `⌘K` / `Ctrl+K` or activating the top-bar search trigger opens a keyboard-first Command Palette to jump to pages, accounts/pockets, tags, quick actions, or search transactions.

## Non-Goals

- No database schema migrations or new backend `ErrorCode` values are required; existing tables, locks, and error codes are reused.
- No separate transfer modal on Rekening & Kantong; transfer shortcuts open the canonical Quick Capture form in Perpindahan mode.
- Local verification only; no production access, release tags, or PR creation are part of this change.

## What Changes

- Add atomic `POST /api/accounts/batch-reconcile` endpoint and `BatchReconcileDialog` on Rekening & Kantong (also reachable via `/accounts?sesuaikan=semua`).
- Add a non-nested sibling "…" `MenuButton` to non-reorder account tiles on Rekening & Kantong.
- Add atomic `POST /api/transactions/bulk` endpoint (`set_category`, `add_tags`, `remove_tags`, `mark_reviewed`) and a `Pilih` bulk selection bar + dialogs on Transaksi.
- Add a `CommandPalette` modal bound to `⌘K` / `Ctrl+K`, the desktop top-bar search trigger, and the phone `Lainnya` sheet.

## Capabilities

### New Capabilities
- None. Project capabilities (`database`, `deployed`, `money`, `personal-data`, `background-jobs`, `api-consumers`, `multi-user`, `llm`) do not change; existing backend money/locking standards and WCAG 2.2 AA UI standards apply.

### Modified Capabilities
- `account-reconciliation`: Add atomic batch balance reconciliation across multiple eligible accounts and pockets.
- `accounts-wallet-view`: Add sibling quick-action "…" menu on non-reorder account tiles.
- `transaction-ledger-management`: Add atomic bulk transaction actions on Transaksi and clarify canonical Quick Capture movement shortcuts from account tiles.
- `executive-sidebar-layout`: Upgrade `⌘K` / `Ctrl+K` and the workspace top-bar trigger to open the Command Palette.

## Impact

- Backend: `backend/app/services/batch_reconcile.py`, `backend/app/services/transaction_bulk.py`, `backend/app/routers/accounts.py`, `backend/app/routers/transactions.py`, and DB-backed tests in `backend/tests/test_batch3_reconcile_and_bulk.py`.
- Frontend: `BatchReconcileDialog.tsx`, `Tile.tsx`, `RekeningGroups.tsx`, `AccountsView.tsx`, `BulkActionBar.tsx`, `BulkActionDialogs.tsx`, `ledger/page.tsx`, `LedgerToolbar.tsx`, `CommandPalette.tsx`, `TopBar.tsx`, `PhoneNav.tsx`, `AppLayout.tsx`, `shortcuts.tsx`, `globals.css`, `en.json`, `id.json`, and unit + accessibility tests.
