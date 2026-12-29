"use client";

import { useId } from "react";
import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { SectionHeader } from "@/components/workspace/lists";
import { useToast } from "@/components/workspace/overlays";
import { useFormat } from "@/lib/format";
import { queryKeys } from "@/lib/queryKeys";
import { getRepayments, markPaid, unmarkPaid, type BillMember, type LedgerRow, type SplitBill } from "@/lib/splitBills";
import type { BillEditorState } from "./useBillEditor";

const PROBLEM_TEXT = {
  no_lines: "shares.noLines", no_members: "shares.noMembers", difference: "shares.difference",
  payer_missing: "shares.payerMissing", total_not_positive: "shares.notPositive", negative_share: "shares.negative",
} as const;

/** What each person owes and, when the owner paid, who has paid back. Nobody is marked without a tap. */
export function SharesSection({ bill, settled, onChange, run }: {
  bill: SplitBill;
  settled: boolean;
  onChange: BillEditorState["change"];
  run: BillEditorState["run"];
}) {
  const t = useTranslations("splitBill");
  const id = useId();
  const format = useFormat();
  const { showToast } = useToast();
  const tracked = bill.payer_is_self && bill.ready;
  const repayments = useQuery({
    queryKey: queryKeys.splitBills.repayments(bill.id, bill.version),
    queryFn: () => getRepayments(bill.id),
    enabled: tracked && settled,
  }).data;
  const problem = bill.problems[0];
  const pay = (request: () => Promise<SplitBill>) => void run(request).catch((error: Error) => showToast(error.message));
  const rowText = (row: LedgerRow) => ({ name: row.name || t("shares.unnamed"), amount: format.money(row.amount), date: format.shortDateAt(row.date) });
  const expense = repayments?.expenses[0];

  return (
    <section aria-labelledby={`${id}-label`} aria-busy={!settled || undefined}>
      <SectionHeader id={`${id}-label`} label={t("shares.label")} aside={tracked && bill.progress && bill.progress.people > 0 ? (
        <span className="aside">{t("shares.progress", { paid: String(bill.progress.paid), people: String(bill.progress.people), remaining: format.money(bill.progress.remaining) })}</span>
      ) : undefined} />
      {problem ? <p className="t-meta">{t(PROBLEM_TEXT[problem])}</p> : (
        <ul>
          {bill.members.map((member) => (
            <ShareRow key={member.person_id} member={member} isPayer={member.person_id === bill.payer_person_id} tracked={tracked && settled}
              suggestions={(repayments?.suggestions[member.person_id] ?? []).map((row) => ({ id: row.id, ...rowText(row) }))}
              expense={bill.expense ? rowText(bill.expense).name : null}
              onPaid={(transaction) => pay(() => markPaid(bill.id, member.person_id, transaction))}
              onUnpaid={() => pay(() => unmarkPaid(bill.id, member.person_id))} />
          ))}
        </ul>
      )}
      {tracked && bill.expense && (
        <p className="sb-expense t-meta">
          <span className="grow">{t("shares.linked", rowText(bill.expense))}</span>
          <button type="button" className="ws-btn ws-btn-quiet ws-btn-sm" onClick={() => onChange((current) => ({ ...current, expense: null }))}>{t("shares.unlinkExpense")}</button>
        </p>
      )}
      {tracked && !bill.expense && expense && (
        <p className="sb-expense t-meta">
          <span className="grow">{t("shares.expense", rowText(expense))}. {t("shares.linkHint")}</span>
          <button type="button" className="ws-btn ws-btn-sm" aria-label={t("shares.linkExpenseFor", { name: rowText(expense).name })}
            onClick={() => onChange((current) => ({ ...current, expense }))}>{t("shares.linkExpense")}</button>
        </p>
      )}
    </section>
  );
}

interface Suggestion { id: string; name: string; amount: string; date: string }

function ShareRow({ member, isPayer, tracked, suggestions, expense, onPaid, onUnpaid }: {
  member: BillMember;
  isPayer: boolean;
  tracked: boolean;
  suggestions: Suggestion[];
  /** The linked spending's name; accepting a transfer then links it too, which the row says first. */
  expense: string | null;
  onPaid: (transaction: string | null) => void;
  onUnpaid: () => void;
}) {
  const t = useTranslations("splitBill");
  const format = useFormat();
  const name = member.is_self ? t("me") : member.name;
  const owes = !isPayer && (member.share ?? 0) > 0;
  return (
    <li className="sb-share">
      <div className="sb-share-line">
        <span className="sb-line-name">
          {name}
          {isPayer && <span className="t-meta"> {t("shares.payer")}</span>}
          {member.paid && <span className="ws-badge sb-paid"><Icon name="check" className="h-3 w-3" />{t("shares.paid")}</span>}
        </span>
        <span className="t-amt">{member.share === null ? "" : format.money(member.share)}</span>
        {tracked && owes && (
          <button type="button" className="ws-btn ws-btn-sm" aria-label={t(member.paid ? "shares.undoPaidFor" : "shares.markPaidFor", { name })}
            onClick={() => (member.paid ? onUnpaid() : onPaid(null))}>
            {t(member.paid ? "shares.undoPaid" : "shares.markPaid")}
          </button>
        )}
      </div>
      {member.paid_share !== null && member.share !== null && member.paid_share !== member.share && (
        <p className="t-meta">{t("shares.changed", { amount: format.money(member.paid_share) })}</p>
      )}
      {tracked && owes && !member.paid && suggestions.map((row) => (
        <div key={row.id} className="sb-suggestion">
          <p className="t-meta">{t("shares.arrived", row)}{expense ? ` ${t("shares.acceptLinks", { expense })}` : ""}</p>
          <button type="button" className="ws-btn ws-btn-sm" aria-label={t("shares.acceptFor", { ...row, name })} onClick={() => onPaid(row.id)}>{t("shares.accept")}</button>
        </div>
      ))}
    </li>
  );
}
