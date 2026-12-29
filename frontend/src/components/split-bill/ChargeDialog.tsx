"use client";

import { useId, useState, type FormEvent } from "react";
import { useTranslations } from "next-intl";
import { Field } from "@/components/workspace/Field";
import { RadioSegments } from "@/components/workspace/primitives";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { formatNumberWithDots, parseNumberFromDots } from "@/lib/utils";
import { DEFAULT_SPREAD, type BillCharge, type ChargeKind, type Spread } from "@/lib/splitBills";
import { FormFooter } from "./FormFooter";

const KINDS: ChargeKind[] = ["tax", "service", "delivery", "discount", "other"];

export function ChargeDialog({ charge, onSave, onClose }: {
  /** Null adds a new one. */
  charge: BillCharge | null;
  onSave: (charge: BillCharge | null) => void;
  onClose: () => void;
}) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  const id = useId();
  const [kind, setKind] = useState<ChargeKind>(charge?.kind ?? "tax");
  const [label, setLabel] = useState(charge?.label ?? "");
  const [amount, setAmount] = useState(charge ? formatNumberWithDots(Math.abs(charge.amount)) : "");
  const [lowers, setLowers] = useState((charge?.amount ?? 0) < 0);
  const [spread, setSpread] = useState<Spread>(charge?.spread ?? DEFAULT_SPREAD.tax);
  const [included, setIncluded] = useState(charge?.included ?? false);
  const [error, setError] = useState("");

  const submit = (event: FormEvent) => {
    event.preventDefault();
    const value = parseNumberFromDots(amount);
    if (value <= 0) {
      setError(t("chargeForm.invalid"));
      return;
    }
    const negative = kind === "discount" || (kind === "other" && lowers);
    onSave({ kind, label: label.trim(), amount: negative ? -value : value, spread, included: kind !== "discount" && included });
    onClose();
  };

  return (
    <ShellDialog open onClose={onClose} title={t("chargeForm.newTitle")} width={480} closeLabel={tc("close")}
      footer={<FormFooter form={`${id}-form`} onClose={onClose} onDelete={charge ? () => { onSave(null); onClose(); } : undefined} />}>
      <form id={`${id}-form`} className="form-stack" onSubmit={submit}>
        <div className="sb-pair">
          <Field id={`${id}-kind`} label={t("chargeForm.kind")}>
            {(aria) => (
              <select {...aria} className="field-control ws-select" value={kind} onChange={(event) => {
                const next = KINDS.find((option) => option === event.target.value) ?? "other";
                setKind(next);
                setSpread(DEFAULT_SPREAD[next]);
              }}>
                {KINDS.map((option) => <option key={option} value={option}>{t(`kinds.${option}`)}</option>)}
              </select>
            )}
          </Field>
          <Field id={`${id}-amount`} label={t("chargeForm.amount")} error={error || undefined}>
            {(aria) => <input {...aria} className="field-control" inputMode="numeric" autoComplete="off" value={amount} onChange={(event) => setAmount(formatNumberWithDots(event.target.value))} />}
          </Field>
        </div>
        <Field id={`${id}-name`} label={t("chargeForm.name")}>
          {(aria) => <input {...aria} className="field-control" maxLength={60} autoComplete="off" value={label} onChange={(event) => setLabel(event.target.value)} />}
        </Field>
        <div className="field">
          <span className="flabel" id={`${id}-spread`}>{t("chargeForm.spread")}</span>
          <RadioSegments labelledBy={`${id}-spread`} value={spread} onChange={setSpread}
            options={[{ value: "ordered", label: t("chargeForm.ordered") }, { value: "equal", label: t("chargeForm.equal") }]} />
        </div>
        {kind === "other" && (
          <label className="field-check">
            <input type="checkbox" checked={lowers} onChange={(event) => setLowers(event.target.checked)} />
            {t("chargeForm.lowers")}
          </label>
        )}
        {kind !== "discount" && (
          <label className="field-check">
            <input type="checkbox" checked={included} onChange={(event) => setIncluded(event.target.checked)} />
            {t("chargeForm.included")}
          </label>
        )}
      </form>
    </ShellDialog>
  );
}
