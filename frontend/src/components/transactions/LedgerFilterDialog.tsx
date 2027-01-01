"use client";

import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { AccountSelectOptions } from "@/components/ui/AccountSelectOptions";
import { RadioSegments } from "@/components/workspace/primitives";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { KAKEIBO_BUCKETS, type KakeiboBucket } from "@/lib/kakeibo";
import { LEDGER_TYPES, UNCATEGORIZED, type LedgerFilters, type LedgerPeriod, type LedgerReviewFilter, type LedgerSourceFilter, type LedgerTypeFilter } from "@/lib/ledgerFilters";
import { queryKeys } from "@/lib/queryKeys";
import { getTags } from "@/lib/tags";
import { bucketName, jakartaDay, ledgerTypeName, useAccountOptionLabels } from "./rows";
import { TagPicker } from "./TagPicker";

const FORM_ID = "ledger-filter-form";
const DATE_ERROR_ID = "ledger-filter-date-error";
const DAY_PATTERN = /^\d{4}-\d{2}-\d{2}$/;

/** The fields the dialog edits; the search stays where it is typed. */
export type FilterDraft = Pick<LedgerFilters, "type" | "account" | "category" | "kakeibo" | "review" | "source" | "waiting" | "dup" | "period" | "from" | "to" | "tags">;

function draftOf(filters: LedgerFilters): FilterDraft {
  const { type, account, category, kakeibo, review, source, waiting, dup, period, from, to, tags } = filters;
  return { type, account, category, kakeibo, review, source, waiting, dup, period, from, to, tags };
}

function dayInputValue(instant: string | null): string {
  if (!instant) return "";
  try {
    return jakartaDay(instant);
  } catch {
    return "";
  }
}

function startInstant(day: string): string | null {
  return DAY_PATTERN.test(day) ? `${day}T00:00:00+07:00` : null;
}

function endInstant(day: string): string | null {
  return DAY_PATTERN.test(day) ? `${day}T23:59:59+07:00` : null;
}

/**
 * "Filter transaksi" (apply-markas-transaksi D8): a draft of every filter, applied with one URL write by
 * "Terapkan"; "Batal", Esc and the close button discard it. "Atur ulang" clears all but the period.
 */
export function LedgerFilterDialog({
  open,
  filters,
  accounts,
  categories,
  onApply,
  onClose,
}: {
  open: boolean;
  filters: LedgerFilters;
  accounts: any[];
  categories: { id: string; name: string; kind: string }[];
  onApply: (draft: FilterDraft) => void;
  onClose: () => void;
}) {
  const t = useTranslations("transactions.filter");
  const terms = useTranslations();
  const accountLabels = useAccountOptionLabels();
  const [draft, setDraft] = useState<FilterDraft>(() => draftOf(filters));
  const [dateError, setDateError] = useState("");
  useEffect(() => {
    if (open) {
      setDraft(draftOf(filters));
      setDateError("");
    }
  }, [open, filters]);
  const set = (patch: Partial<FilterDraft>) => setDraft((current) => ({ ...current, ...patch }));
  // Archived tags stay on their rows, so the filter offers them too (transaction-tags, "Managing Tags").
  const tags = useQuery({ queryKey: queryKeys.tags.list(true), queryFn: () => getTags(true), enabled: open }).data?.tags ?? [];
  const tagName = (id: string) => tags.find((tag) => tag.id === id)?.name ?? "…";

  const fromDay = dayInputValue(draft.from);
  const toDay = dayInputValue(draft.to);

  const onPeriodChange = (period: LedgerPeriod) => {
    setDateError("");
    if (period !== "all") set({ period, from: null, to: null });
    else set({ period });
  };

  const onFromChange = (day: string) => {
    setDateError("");
    const nextFrom = startInstant(day);
    set({ from: nextFrom, ...(nextFrom ? { period: "all" } : {}) });
  };

  const onToChange = (day: string) => {
    setDateError("");
    const nextTo = endInstant(day);
    set({ to: nextTo, ...(nextTo ? { period: "all" } : {}) });
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    if (fromDay && toDay && fromDay > toDay) {
      setDateError(t("invalidDateRange"));
      return;
    }
    setDateError("");
    onApply(draft);
  };

  const footer = (
    <>
      <button
        type="button"
        className="ws-btn ws-btn-quiet"
        onClick={() => {
          setDateError("");
          set({ type: "all", account: "all", category: "all", kakeibo: "all", review: "all", source: "all", waiting: false, dup: false, from: null, to: null, tags: [] });
        }}
      >
        {t("reset")}
      </button>
      <span className="grow" />
      <button type="button" className="ws-btn" onClick={onClose}>{terms("common.cancel")}</button>
      <button type="submit" form={FORM_ID} className="ws-btn ws-btn-ink">{t("apply")}</button>
    </>
  );

  return (
    <ShellDialog discardable open={open} onClose={onClose} title={t("title")} width={640} closeLabel={t("close")} footer={footer}>
      <form id={FORM_ID} className="form-stack" onSubmit={handleSubmit}>
        <div className="field">
          <label htmlFor="ledger-filter-type">{t("type")}</label>
          <select id="ledger-filter-type" className="field-control" value={draft.type} onChange={(event) => set({ type: event.target.value as LedgerTypeFilter })}>
            {LEDGER_TYPES.map((type) => <option key={type} value={type}>{ledgerTypeName(terms, type)}</option>)}
          </select>
        </div>
        <div className="field">
          <label htmlFor="ledger-filter-account">{t("account")}</label>
          <select id="ledger-filter-account" className="field-control" value={draft.account} onChange={(event) => set({ account: event.target.value })}>
            <option value="all">{t("allAccounts")}</option>
            <AccountSelectOptions labels={accountLabels} accounts={accounts} allowParentSelection={true} includeCredit />
          </select>
        </div>
        <div className="field">
          <label htmlFor="ledger-filter-category">{t("category")}</label>
          <select id="ledger-filter-category" className="field-control" value={draft.category} onChange={(event) => set({ category: event.target.value })}>
            <option value="all">{t("allCategories")}</option>
            <option value={UNCATEGORIZED}>{terms("terms.noCategory")}</option>
            <optgroup label={terms("terms.spending")}>
              {categories.filter((category) => category.kind !== "income").map((category) => (
                <option key={category.id} value={category.id}>{category.name}</option>
              ))}
            </optgroup>
            <optgroup label={terms("terms.income")}>
              {categories.filter((category) => category.kind === "income").map((category) => (
                <option key={category.id} value={category.id}>{category.name}</option>
              ))}
            </optgroup>
          </select>
        </div>
        <div className="field">
          <label htmlFor="ledger-filter-pillar">{t("pillar")}</label>
          <select id="ledger-filter-pillar" className="field-control" value={draft.kakeibo} onChange={(event) => set({ kakeibo: event.target.value as KakeiboBucket | "all" })}>
            <option value="all">{t("allPillars")}</option>
            {KAKEIBO_BUCKETS.map((bucket) => <option key={bucket.value} value={bucket.value}>{bucketName(terms, bucket.value)}</option>)}
          </select>
        </div>
        <TagPicker
          id="ledger-filter-tags"
          label={t("tags")}
          allowCreate={false}
          includeArchived
          value={draft.tags.map((id) => ({ id, name: tagName(id) }))}
          onChange={(next) => set({ tags: next.flatMap((choice) => (choice.id ? [choice.id] : [])) })}
        />
        <div className="field">
          <span className="flabel" id="ledger-filter-status">{t("status")}</span>
          <RadioSegments<LedgerReviewFilter>
            labelledBy="ledger-filter-status"
            options={[
              { value: "all", label: t("statusAll") },
              { value: "needs_review", label: t("needsReview") },
              { value: "auto", label: t("auto") },
              { value: "reviewed", label: t("reviewed") },
            ]}
            value={draft.review}
            onChange={(review) => set({ review })}
          />
        </div>
        <div className="field">
          <span className="flabel" id="ledger-filter-source">{t("source")}</span>
          <RadioSegments<LedgerSourceFilter>
            labelledBy="ledger-filter-source"
            options={[
              { value: "all", label: t("sourceAll") },
              { value: "notification", label: terms("transactions.chips.phone") },
              { value: "capture", label: terms("transactions.chips.typed") },
            ]}
            value={draft.source}
            onChange={(source) => set({ source })}
          />
        </div>
        <label className="field-check">
          <input type="checkbox" checked={draft.waiting} onChange={(event) => set({ waiting: event.target.checked })} />
          {t("waitingOnly")}
        </label>
        {(filters.dup || draft.dup) && (
          <label className="field-check">
            <input type="checkbox" checked={draft.dup} onChange={(event) => set({ dup: event.target.checked })} />
            {t("duplicates")}
          </label>
        )}
        <div className="field">
          <span className="flabel" id="ledger-filter-period">{t("period")}</span>
          <RadioSegments<LedgerPeriod>
            labelledBy="ledger-filter-period"
            options={[
              { value: "cycle", label: terms("terms.payCycle") },
              { value: "month", label: terms("terms.calendarMonth") },
              { value: "all", label: terms("transactions.periods.all") },
            ]}
            value={draft.period}
            onChange={onPeriodChange}
          />
        </div>
        <div className="form-grid">
          <div className="field">
            <label htmlFor="ledger-filter-from">{t("fromDate")}</label>
            <input
              id="ledger-filter-from"
              type="date"
              className="field-control"
              value={fromDay}
              aria-invalid={dateError ? "true" : undefined}
              aria-describedby={dateError ? DATE_ERROR_ID : undefined}
              onChange={(event) => onFromChange(event.target.value)}
            />
          </div>
          <div className="field">
            <label htmlFor="ledger-filter-to">{t("toDate")}</label>
            <input
              id="ledger-filter-to"
              type="date"
              className="field-control"
              value={toDay}
              aria-invalid={dateError ? "true" : undefined}
              aria-describedby={dateError ? DATE_ERROR_ID : undefined}
              onChange={(event) => onToChange(event.target.value)}
            />
          </div>
        </div>
        {dateError && <p id={DATE_ERROR_ID} role="alert" className="form-alert">{dateError}</p>}
      </form>
    </ShellDialog>
  );
}
