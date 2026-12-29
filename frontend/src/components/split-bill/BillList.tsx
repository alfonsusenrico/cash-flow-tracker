"use client";

import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { ListRow, SectionHeader } from "@/components/workspace/lists";
import { EmptyState, ErrorState, Skeleton } from "@/components/workspace/primitives";
import { useFormat } from "@/lib/format";
import { queryKeys } from "@/lib/queryKeys";
import { getBills, type BillSummary } from "@/lib/splitBills";

export function BillList({ onOpen }: { onOpen: (id: string) => void }) {
  const t = useTranslations("splitBill");
  const query = useQuery({ queryKey: queryKeys.splitBills.list, queryFn: getBills });
  if (query.isError && !query.data) return <ErrorState message={t("page.failed")} onRetry={() => void query.refetch()} />;
  if (!query.data) {
    return (
      <section aria-label={t("list.loading")} aria-busy="true">
        {[0, 1, 2].map((row) => <Skeleton key={row} className="mb-2 h-16 w-full" />)}
      </section>
    );
  }
  if (!query.data.bills.length) return <EmptyState title={t("list.empty")}>{t("list.emptyHint")}</EmptyState>;
  return (
    <section aria-labelledby="sb-list">
      <SectionHeader id="sb-list" label={t("list.label")} />
      <ul className="list">
        {query.data.bills.map((bill) => <li key={bill.id}><BillRow bill={bill} onOpen={onOpen} /></li>)}
      </ul>
    </section>
  );
}

function BillRow({ bill, onOpen }: { bill: BillSummary; onOpen: (id: string) => void }) {
  const t = useTranslations("splitBill");
  const format = useFormat();
  const { progress } = bill;
  const status = !bill.ready ? t("list.draft")
    : !progress || !progress.people ? null
      : progress.paid === progress.people ? t("list.allPaid") : t("list.progress", { paid: String(progress.paid), people: String(progress.people) });
  const date = format.shortDate(bill.bill_date);
  // One status says more than the payer, and both do not fit a phone's row.
  const meta = status ? `${date} · ${status}`
    : t("list.meta", { date, people: bill.people, payer: bill.payer_is_self ? t("me") : bill.payer_name ?? t("nobody") });
  return (
    <ListRow
      layout="stacked"
      rowKey={bill.id}
      onClick={() => onOpen(bill.id)}
      title={bill.title || t("untitled")}
      meta={meta}
      amount={bill.total > 0 ? <span className="t-amt">{format.money(bill.total)}</span> : undefined}
      chevron
    />
  );
}
