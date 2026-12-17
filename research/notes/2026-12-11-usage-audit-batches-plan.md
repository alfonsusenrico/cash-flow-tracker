# Phased Plan: Usage Audit Fixes, Bibit Capture, Source-First Capture & Web Productivity

- **Date:** 2026-12-11
- **Base Revision:** `origin/main` (`8ea087ee`)
- **Owner Direction:** Execute all audited fixes and improvements completely in dependency-ordered batches, keeping `OVO` out of scope (rarely used) and onboarding `Bibit` (`com.bibit.bibitid`) safely so monthly RDN BCA -> Bibit auto-topups are captured and reviewable without guessing unseen notification wording.
- **Capabilities:** No new project capabilities are added. Existing capabilities in force: `database`, `deployed`, `money`, `personal-data`, `background-jobs`, `api-consumers`, `multi-user`, `llm`.

## Non-Goals
- No `OVO` (`ovo.id`) ingestion support.
- No speculative regex parser for unseen Bibit notification templates (capture safely into `Tinjau` first, then promote to automatic `RDN BCA -> Bibit` top-up once real monthly auto-debit wording is observed).
- No removal of receipt upload schema/UI until explicitly decided by the owner.
- No direct production server (`msi`) edits or unapproved deployments.

---

## Batch 1 — Capture & Companion Reliability, Notification-Bar Actions & Bibit Capture

### Batch 1A — Backend (`feat/source-pocket-quick-options-and-bibit-capture`)
- **OpenSpec change:** `openspec/changes/add-source-pocket-quick-options-bibit-and-capture-verbs/`
- **Scope:**
  1. Add optional backward-compatible `quick_options` (up to 2 top eligible source pockets with `id` and sanitized `label`) to `source_pocket` confirmation payloads in `notification_source_pocket.py`.
  2. Register `com.bibit.bibitid` (`bibit`, `"Bibit"`) in `SUPPORTED_PACKAGES` and `INSTITUTION_LABELS`, ignore unsettled/promotional Bibit noise, and safely route settled Bibit amount notifications into `Tinjau` (`needs_review`, `bibit_topup_review_required`) without booking them as ordinary spending expenses.
  3. Extend `Tulis transaksi` (`capture_parsing.py` / `capture_resolution.py`) to accept common Indonesian transfer verbs (`transfer ... ke ...`, `tf ... ke ...`, `geser ... ke ...`) and credit-bill payment phrasing (`bayar <credit account> ... dari <source>`).
- **Verification Gate:** Fresh PostgreSQL 16 + Flyway `V1`–`V60`, targeted regression tests, full backend `pytest` suite (`0` failed, `0` skipped), `openspec validate --all --strict`, `git diff --check`.

### Batch 1B — Mobile Companion (`fix/companion-parser-and-notifications`)
- **OpenSpec change:** `mobile/openspec/changes/fix-companion-parser-notifications-and-bibit/`
- **Scope:**
  1. Fix `NotificationProcessor.kt` decimal-cent 100× amount bug by routing amount extraction through `CaptureClassifier.parseIdrAmount`.
  2. Align mobile parser parity with backend: require `MOVE_VERB_PATTERN` on Jago single-pocket moves, add `JAGO_TRANSFER_OUT_PATTERN`, `BCA_RDN_PATTERN`, and `STOCKBIT_DEPOSIT_PATTERN`, and fix `gopayInRegex` label (`Transfer Masuk`, package-scoped).
  3. Add lockscreen privacy (`VISIBILITY_PRIVATE` + generic `publicVersion`) in `MappingConfirmationNotifier.kt` and `TransactionNotifier.kt` (plus channel-importance guard in `MappingConfirmationNotifier.kt`).
  4. Add 1-tap notification-bar source-pocket actions (up to 2 `quick_options` buttons + `"Pilih lain"` fallback) via `SourcePocketAnswerReceiver` reusing `SourcePocketReplies`.
  5. Register `com.bibit.bibitid` (`Bibit`) in `FinancialSourceRegistry.kt`, `ActivityFilter.kt`, and `AndroidManifest.xml` `<queries>` (with safe `KEEP_LOCAL` filtering for unsettled/promo Bibit notices).
  6. Stabilize pre-existing `PurposeQuestionUiTest > chipsAndTextAnswerAreReachableAtLargeText` coroutine test flake.
- **Verification Gate:** `./gradlew --no-daemon testDebugUnitTest` (`0` failures, `0` errors), `./gradlew --no-daemon lintDebug`, `./gradlew --no-daemon assembleDebug`, `openspec validate --all --strict` in `mobile/`, `git diff --check`. Post-merge: tag `android-v2.4.9`, verify SHA-256, and install signed APK onto connected Tecno phone.

---

## Batch 2 — Source-First `Catat transaksi` & Credit-Bill Payment UX

- **Branch:** `feat/source-first-capture-and-credit-bills` (branched from `origin/main` after Batch 1 merges, or independently from `origin/main` — no overlap with Batch 1 files).
- **OpenSpec change:** `openspec/changes/upgrade-source-first-capture-and-credit-bills/` (to be drafted as Batch 2 starts).
- **Scope:**
  1. Move Source / `Arah perpindahan` above `Nominal` in `ManualView`, remember last-used source per mode, and avoid defaulting to `Rp 0` liquid accounts when a funded liquid account exists.
  2. Live inline balance validation (`Sisa setelahnya` preview, inline error, disabled submit without clearing typed digits) for liquid `Pengeluaran` and liquid `Perpindahan`; non-blocking limit warning for credit `Pengeluaran`.
  3. Balance-aware quick chips: disable over-balance `+10k..+500k` chips + add `Semua` in `Pengeluaran`; balance-relative chips (`25%`, `50%`, `Semua`) in `Perpindahan`; show both **`Bayar bulan ini`** and **`Bayar semua utang`** (when `credit_owed > next_due.left_to_pay`) for credit-bill targets.
  4. Clearer `Bayar tagihan` copy/placeholder for credit targets, auto-switch affordance from `Pengeluaran -> Bayar tagihan / utang`, and 1-click `Bayar` on `Target & Tagihan` bill rows.
  5. Mirror inline balance feedback in `MovementEditDialog` and `TransactionEditDialog`.
- **Verification Gate:** Frontend `type-check`, `lint`, Vitest suite, `build`, headless Chromium (`--use-mock-keychain`) + `axe-core` WCAG 2.2 AA audit in light/dark themes at desktop and phone widths, `openspec validate --all --strict`.

---

## Batch 3 — Batch Reconciliation & Web Productivity Suite (#4–#7)

- **Branch:** `feat/reconcile-bulk-and-command-palette` (branched from `origin/main` after Batch 2 merges).
- **OpenSpec change:** `openspec/changes/add-batch-reconcile-bulk-actions-and-command-palette/` (to be drafted as Batch 3 starts).
- **Scope:**
  1. **#4 Batch pocket balance reconciliation:** Atomic `POST /api/accounts/batch-reconcile` endpoint + `"Rekonsiliasi massal"` dialog on `Rekening & Kantong`.
  2. **#7 Account-tile `"…"` quick menu** on non-reorder tiles (`Sesuaikan saldo`, `Cocokkan saldo`, `Pindah saldo dari sini`, `Lihat transaksi`).
  3. **#5 Bulk actions on `Transaksi`:** `POST /api/transactions/bulk` + multi-select bar (`Ubah kategori`, `Tambah/hapus tag`, `Tandai sudah diperiksa`, 2-row movement merge).
  4. **#6 `⌘K` Command palette:** Keyboard-first modal jumping to pages, accounts/pockets, tags, quick actions, and transaction search fallback.
- **Verification Gate:** Fresh PostgreSQL 16 + Flyway `V1`–`V60`, full backend `pytest`, frontend `type-check` + `lint` + Vitest + `build`, headless Chromium (`--use-mock-keychain`) + `axe-core` WCAG 2.2 AA audit in light/dark themes at desktop and phone widths, `openspec validate --all --strict`.
