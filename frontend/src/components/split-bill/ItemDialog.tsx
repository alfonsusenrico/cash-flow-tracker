"use client";

import { useId, useState, type FormEvent } from "react";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { Field } from "@/components/workspace/Field";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { formatDecimalInput, formatNumberWithDots, parseDecimal, parseNumberFromDots } from "@/lib/utils";
import type { BillLine, BillMember } from "@/lib/splitBills";
import { FormFooter } from "./FormFooter";

const MAX_PORTIONS = 99;

export function ItemDialog({ line, members, onSave, onClose }: {
  line: BillLine;
  members: BillMember[];
  onSave: (line: BillLine | null) => void;
  onClose: () => void;
}) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  const id = useId();
  const [name, setName] = useState(line.name);
  const [quantity, setQuantity] = useState(formatDecimalInput(line.quantity));
  const [amount, setAmount] = useState(formatNumberWithDots(line.amount));
  const [weights, setWeights] = useState<Record<string, number>>(
    () => Object.fromEntries(line.shares.map((share) => [share.person_id, share.weight])));
  const [error, setError] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const count = parseDecimal(quantity);
    if (!name.trim() || !(count > 0)) {
      setError(t("itemForm.invalid"));
      return;
    }
    const shares = members.filter((member) => weights[member.person_id] > 0)
      .map((member) => ({ person_id: member.person_id, weight: weights[member.person_id] }));
    onSave({ name: name.trim(), quantity: count, amount: parseNumberFromDots(amount), shares });
    onClose();
  };
  const step = (person: string, by: number) => setWeights((current) => ({
    ...current, [person]: Math.min(MAX_PORTIONS, Math.max(0, (current[person] ?? 0) + by)),
  }));

  return (
    <ShellDialog open onClose={onClose} title={t("itemForm.title")} width={480} closeLabel={tc("close")}
      footer={<FormFooter form={`${id}-form`} onClose={onClose} onDelete={() => { onSave(null); onClose(); }} />}>
      <form id={`${id}-form`} className="form-stack" onSubmit={submit}>
        <Field id={`${id}-name`} label={t("itemForm.name")} error={error || undefined}>
          {(aria) => <input {...aria} className="field-control" maxLength={120} autoComplete="off" value={name} onChange={(event) => setName(event.target.value)} />}
        </Field>
        <div className="sb-pair">
          <Field id={`${id}-quantity`} label={t("itemForm.quantity")}>
            {(aria) => <input {...aria} className="field-control" inputMode="decimal" autoComplete="off" value={quantity} onChange={(event) => setQuantity(formatDecimalInput(event.target.value))} />}
          </Field>
          <Field id={`${id}-amount`} label={t("itemForm.amount")}>
            {(aria) => <input {...aria} className="field-control" inputMode="numeric" autoComplete="off" value={amount} onChange={(event) => setAmount(formatNumberWithDots(event.target.value))} />}
          </Field>
        </div>
        {members.length > 1 && (
          <div role="group" aria-labelledby={`${id}-portions`} aria-describedby={`${id}-portions-hint`}>
            <p id={`${id}-portions`} className="t-label">{t("itemForm.portions")}</p>
            <p id={`${id}-portions-hint`} className="t-meta sb-hint">{t("itemForm.portionsHint")}</p>
            <ul>
              {members.map((member) => {
                const person = member.is_self ? t("me") : member.name;
                const weight = weights[member.person_id] ?? 0;
                return (
                  <li key={member.person_id} className="sb-portion">
                    <span className="sb-line-name">{person}</span>
                    <button type="button" className="ws-icon-btn" aria-label={t("itemForm.fewer", { name: person })} disabled={!weight} onClick={() => step(member.person_id, -1)}>
                      <Icon name="minus-circle" className="h-4 w-4" />
                    </button>
                    <span className="t-amt sb-weight" aria-live="polite">{weight}</span>
                    <button type="button" className="ws-icon-btn" aria-label={t("itemForm.more", { name: person })} onClick={() => step(member.person_id, 1)}>
                      <Icon name="plus-circle" className="h-4 w-4" />
                    </button>
                  </li>
                );
              })}
            </ul>
          </div>
        )}
      </form>
    </ShellDialog>
  );
}
