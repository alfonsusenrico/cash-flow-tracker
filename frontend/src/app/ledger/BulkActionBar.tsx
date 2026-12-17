"use client";

import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import type { LedgerRow } from "@/components/transactions/types";

export const BULK_LIMIT = 200;

/**
 * Sticky multi-select action bar on Transaksi (`selectionMode === "bulk"`).
 * Supports selecting up to 200 visible rows for atomic category, tag, and review updates,
 * plus the 2-row transfer merge shortcut when two unlinked rows are chosen.
 */
export function BulkActionBar({
  selected,
  visibleCount,
  allVisibleSelected,
  error,
  pending,
  onSelectAllVisible,
  onClearAll,
  onOpenCategory,
  onOpenAddTags,
  onOpenRemoveTags,
  onMarkReviewed,
  onMerge,
  onDone,
}: {
  selected: LedgerRow[];
  visibleCount: number;
  allVisibleSelected: boolean;
  error: string;
  pending: boolean;
  onSelectAllVisible: () => void;
  onClearAll: () => void;
  onOpenCategory: () => void;
  onOpenAddTags: () => void;
  onOpenRemoveTags: () => void;
  onMarkReviewed: () => void;
  onMerge: () => void;
  onDone: () => void;
}) {
  const t = useTranslations("transactions");
  const count = selected.length;
  const canMergePair =
    count === 2 &&
    !selected[0].movement_id &&
    !selected[1].movement_id &&
    selected[0].type !== selected[1].type;

  return (
    <div className="sel-bar bulk-bar is-sticky" role="region" aria-label={t("bulk.region")}>
      <span className="t-body tabular-nums" aria-live="polite">
        {t("bulk.count", { count })}
      </span>
      {visibleCount > 0 && (
        <button
          type="button"
          className="ws-btn ws-btn-quiet"
          disabled={pending}
          onClick={allVisibleSelected ? onClearAll : onSelectAllVisible}
        >
          {allVisibleSelected ? t("bulk.clearAll") : t("bulk.selectAll")}
        </button>
      )}
      <span className="grow" />
      <div className="bulk-bar-actions">
        <button type="button" className="ws-btn" disabled={count === 0 || pending} onClick={onOpenCategory}>
          <Icon name="categories" className="h-4 w-4" />
          {t("bulk.category")}
        </button>
        <button type="button" className="ws-btn" disabled={count === 0 || pending} onClick={onOpenAddTags}>
          <Icon name="tag" className="h-4 w-4" />
          {t("bulk.addTags")}
        </button>
        <button type="button" className="ws-btn" disabled={count === 0 || pending} onClick={onOpenRemoveTags}>
          {t("bulk.removeTags")}
        </button>
        <button type="button" className="ws-btn ws-btn-ink" disabled={count === 0 || pending} onClick={onMarkReviewed}>
          <Icon name="check" className="h-4 w-4" />
          {t("bulk.markReviewed")}
        </button>
        {canMergePair && (
          <button type="button" className="ws-btn" disabled={pending} onClick={onMerge}>
            <Icon name="swap" className="h-4 w-4" />
            {t("merge.action")}
          </button>
        )}
        <button type="button" className="ws-btn ws-btn-quiet" disabled={pending} onClick={onDone}>
          {t("bulk.done")}
        </button>
      </div>
      {count >= BULK_LIMIT && <p className="t-meta">{t("bulk.limitReached")}</p>}
      {error && (
        <p role="alert" className="err">
          {error}
        </p>
      )}
    </div>
  );
}
