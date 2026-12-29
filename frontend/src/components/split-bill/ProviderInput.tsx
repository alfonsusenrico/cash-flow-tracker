"use client";

import { useTranslations } from "next-intl";
import { Field } from "@/components/workspace/Field";

const PROVIDERS = ["BCA", "Mandiri", "BRI", "BNI", "Jago", "SeaBank", "GoPay", "ShopeePay", "DANA", "OVO"];

/** Common names are suggested; any other bank or e-wallet can be typed. */
export function ProviderInput({ id, value, onChange }: { id: string; value: string; onChange: (value: string) => void }) {
  const t = useTranslations("splitBill");
  return (
    <Field id={id} label={t("send.provider")}>
      {(aria) => (
        <>
          <input {...aria} className="field-control" list={`${id}-options`} maxLength={40} autoComplete="off" value={value} onChange={(event) => onChange(event.target.value)} />
          <datalist id={`${id}-options`}>{PROVIDERS.map((provider) => <option key={provider} value={provider} />)}</datalist>
        </>
      )}
    </Field>
  );
}
