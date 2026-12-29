"use client";

import { useId, useRef, useState, type FormEvent } from "react";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { Field } from "@/components/workspace/Field";
import { SectionHeader } from "@/components/workspace/lists";
import { Skeleton } from "@/components/workspace/primitives";
import { useFormat } from "@/lib/format";
import { formatNumberWithDots, parseNumberFromDots } from "@/lib/utils";
import { toggleShare, withCharge, withLine, type BillCharge, type BillLine, type SplitBill } from "@/lib/splitBills";
import { ChargeDialog } from "./ChargeDialog";
import { CommitInput } from "./CommitInput";
import { ItemDialog } from "./ItemDialog";
import { PersonChip } from "./PersonChip";
import type { BillChange } from "./useBillEditor";

type Editing = { kind: "line" | "charge"; index: number };

/** The items with who shares each, then charges and the total. Everything is shared by everyone until tapped. */
export function ItemsSection({ bill, reading, settled, onChange }: {
  bill: SplitBill;
  reading: boolean;
  settled: boolean;
  onChange: (step: BillChange) => void;
}) {
  const t = useTranslations("splitBill");
  const id = useId();
  const format = useFormat();
  const [editing, setEditing] = useState<Editing | null>(null);
  const line = editing?.kind === "line" ? bill.lines[editing.index] : undefined;
  const chargeAmount = (charge: BillCharge) => format.money(charge.amount);
  const chargeName = (charge: BillCharge) => charge.label || t(`kinds.${charge.kind}`);

  return (
    <section aria-labelledby={`${id}-label`} aria-busy={reading || undefined}>
      <SectionHeader id={`${id}-label`} label={t("items.label")} />
      {reading && !bill.lines.length ? (
        <div role="img" aria-label={t("items.loading")}>
          {[0, 1, 2, 3].map((row) => <Skeleton key={row} className="mb-2 h-12 w-full" />)}
        </div>
      ) : (
        <>
          {bill.lines.length > 0 && bill.members.length > 1 && <p className="t-meta sb-hint">{t("items.hint")}</p>}
          <ul className="sb-items">
            {bill.lines.map((item, index) => (
              <ItemRow
                key={index}
                item={item}
                bill={bill}
                onEdit={() => setEditing({ kind: "line", index })}
                onLine={(next) => onChange((current) => (current.lines[index] ? withLine(current, index, next(current.lines[index])) : current))}
              />
            ))}
            {bill.charges.map((charge, index) => (
              <li key={`charge-${index}`}>
                <button type="button" className="sb-line" aria-haspopup="dialog" onClick={() => setEditing({ kind: "charge", index })}
                  aria-label={t("charges.edit", { charge: chargeName(charge), amount: chargeAmount(charge) })}>
                  <span className="sb-line-name">
                    {chargeName(charge)}
                    <span className="t-meta"> {t(`charges.${charge.included ? "included" : charge.spread}`)}</span>
                  </span>
                  <span className="t-amt">{chargeAmount(charge)}</span>
                </button>
              </li>
            ))}
          </ul>
          <NewItem onAdd={(item) => onChange((current) => withLine(current, current.lines.length, item))} />
          <button type="button" className="ws-btn ws-btn-quiet sb-add-charge" aria-haspopup="dialog"
            onClick={() => setEditing({ kind: "charge", index: bill.charges.length })}>
            <Icon name="plus" className="h-4 w-4" />
            {t("charges.add")}
          </button>
          <Total bill={bill} settled={settled} onChange={onChange} />
        </>
      )}
      {editing && line && (
        <ItemDialog
          line={line}
          members={bill.members}
          onClose={() => setEditing(null)}
          onSave={(next) => onChange((current) => withLine(current, editing.index, next))}
        />
      )}
      {editing?.kind === "charge" && (
        <ChargeDialog
          charge={bill.charges[editing.index] ?? null}
          onClose={() => setEditing(null)}
          onSave={(next) => onChange((current) => withCharge(current, editing.index, next))}
        />
      )}
    </section>
  );
}

function ItemRow({ item, bill, onEdit, onLine }: {
  item: BillLine;
  bill: SplitBill;
  onEdit: () => void;
  onLine: (step: (line: BillLine) => BillLine) => void;
}) {
  const t = useTranslations("splitBill");
  const format = useFormat();
  const memberIds = bill.members.map((member) => member.person_id);
  return (
    <li>
      <button type="button" className="sb-line" aria-haspopup="dialog" onClick={onEdit}
        aria-label={t("items.edit", { item: item.name, amount: format.money(item.amount) })}>
        <span className="sb-line-name">
          {item.quantity !== 1 && <span className="t-meta">{format.decimal(item.quantity, 3)}× </span>}
          {item.name}
        </span>
        <span className="t-amt">{format.money(item.amount)}</span>
      </button>
      {bill.members.length > 1 && (
        <div className="sb-chips" role="group" aria-label={t("items.sharedBy", { item: item.name })}>
          <PersonChip pressed={!item.shares.length} onClick={() => onLine((line) => ({ ...line, shares: [] }))}>
            {t("items.everyone")}
          </PersonChip>
          {bill.members.map((member) => {
            const share = item.shares.find((candidate) => candidate.person_id === member.person_id);
            const name = member.is_self ? t("me") : member.name;
            return (
              <PersonChip key={member.person_id} pressed={Boolean(share)} onClick={() => onLine((line) => toggleShare(line, member.person_id, memberIds))}>
                {share && share.weight > 1 ? t("items.weighted", { name, weight: String(share.weight) }) : name}
              </PersonChip>
            );
          })}
        </div>
      )}
    </li>
  );
}

/** Typing a bill is name, price, Enter, and again; the name may stay empty. */
function NewItem({ onAdd }: { onAdd: (item: BillLine) => void }) {
  const t = useTranslations("splitBill");
  const id = useId();
  const nameInput = useRef<HTMLInputElement>(null);
  const [name, setName] = useState("");
  const [amount, setAmount] = useState("");
  const value = parseNumberFromDots(amount);
  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (value <= 0) return;
    onAdd({ name: name.trim() || t("items.defaultName"), quantity: 1, amount: value, shares: [] });
    setName("");
    setAmount("");
    nameInput.current?.focus();
  };
  return (
    <form className="sb-new-item" onSubmit={submit}>
      <Field id={`${id}-name`} label={t("items.newName")}>
        {(aria) => <input {...aria} ref={nameInput} className="field-control" maxLength={120} autoComplete="off" value={name} onChange={(event) => setName(event.target.value)} />}
      </Field>
      <Field id={`${id}-amount`} label={t("items.newAmount")}>
        {(aria) => (
          <input {...aria} className="field-control" inputMode="numeric" autoComplete="off" enterKeyHint="done" value={amount}
            onChange={(event) => setAmount(formatNumberWithDots(event.target.value))} />
        )}
      </Field>
      <button type="submit" className="ws-btn" disabled={value <= 0}>{t("items.add")}</button>
    </form>
  );
}

function Total({ bill, settled, onChange }: { bill: SplitBill; settled: boolean; onChange: (step: BillChange) => void }) {
  const t = useTranslations("splitBill");
  const id = useId();
  const format = useFormat();
  const { difference } = bill;
  const sum = bill.total - difference;
  const differs = difference !== 0 && bill.lines.length > 0;
  const hint = !settled || !bill.lines.length || differs ? undefined
    : bill.printed_total === null ? t("total.computed", { amount: format.money(sum) }) : t("total.matches");
  return (
    <>
      <Field id={`${id}-total`} label={t("total.label")} hint={hint} className="sb-total">
        {(aria) => (
          <CommitInput {...aria} className="field-control input-money" inputMode="numeric" autoComplete="off" enterKeyHint="done"
            value={bill.printed_total === null ? "" : formatNumberWithDots(bill.printed_total)}
            format={formatNumberWithDots}
            onCommit={(text) => onChange((current) => ({ ...current, printed_total: parseNumberFromDots(text) || null }))} />
        )}
      </Field>
      <div role="status">
        {settled && differs && (
          <div className="box sb-difference">
            <Icon name="alert" className="h-4 w-4" />
            <div className="grow">
              <p className="t-strong">{t("total.difference", { amount: format.money(Math.abs(difference)) })}</p>
              <p className="t-body">{t("total.explain", { sum: format.money(sum), total: format.money(bill.total) })}</p>
              <div className="sb-actions">
                <button type="button" className="ws-btn" onClick={() => onChange((current) => withCharge(current, current.charges.length, {
                  kind: "other", label: "", amount: difference, spread: "equal", included: false,
                }))}>
                  {t("total.addDifference")}
                </button>
                {sum > 0 && (
                  <button type="button" className="ws-btn" onClick={() => onChange((current) => ({ ...current, printed_total: null }))}>
                    {t("total.useSum", { amount: format.money(sum) })}
                  </button>
                )}
              </div>
            </div>
          </div>
        )}
      </div>
    </>
  );
}
