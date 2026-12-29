"use client";

import { useId, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { Field } from "@/components/workspace/Field";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { queryKeys } from "@/lib/queryKeys";
import { deletePerson, PAYMENT_LIMIT, savePerson, type Payment, type SplitPerson } from "@/lib/splitBills";
import { FormFooter } from "./FormFooter";
import { ProviderInput } from "./ProviderInput";

const NO_PAYMENT: Payment = { provider: "", number: "", holder: "" };

/** A person's name, WhatsApp number and accounts. */
export function PersonDialog({ person, onSaved, onClose }: {
  /** Null adds a person. */
  person: SplitPerson | null;
  onSaved?: (person: SplitPerson) => void;
  onClose: () => void;
}) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  const id = useId();
  const client = useQueryClient();
  const [name, setName] = useState(person?.name ?? "");
  const [phone, setPhone] = useState(person?.phone ? `+${person.phone}` : "");
  const [payments, setPayments] = useState<Payment[]>(person?.payments.length ? person.payments : [NO_PAYMENT]);
  const [deleting, setDeleting] = useState(false);
  const [error, setError] = useState("");
  const done = () => {
    void client.invalidateQueries({ queryKey: queryKeys.splitBills.all });
    onClose();
  };
  const save = useMutation({
    mutationFn: () => {
      if (!name.trim()) throw new Error(t("person.nameRequired"));
      const filled = payments.filter((payment) => payment.provider.trim() || payment.number.trim());
      if (filled.some((payment) => !payment.provider.trim() || !payment.number.trim())) throw new Error(t("person.paymentInvalid"));
      return savePerson(person?.id ?? null, { name: name.trim(), phone: phone.trim() || null, payments: filled });
    },
    onSuccess: (saved) => {
      onSaved?.(saved);
      done();
    },
    onError: (failure: Error) => setError(failure.message),
  });
  const remove = useMutation({
    mutationFn: (personId: string) => deletePerson(personId),
    onSuccess: done,
    onError: (failure: Error) => setError(failure.message),
  });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    setError("");
    save.mutate();
  };
  const update = (index: number, change: Partial<Payment>) =>
    setPayments((current) => current.map((payment, position) => (position === index ? { ...payment, ...change } : payment)));

  const footer = deleting && person ? (
    <>
      <p className="grow-text t-body" role="alert">{t("person.deleteConfirm", { name: person.name })}</p>
      <button type="button" className="ws-btn" autoFocus onClick={() => setDeleting(false)}>{t("form.cancel")}</button>
      <button type="button" className="ws-btn ws-btn-danger" disabled={remove.isPending} onClick={() => remove.mutate(person.id)}>{t("form.delete")}</button>
    </>
  ) : (
    <FormFooter form={`${id}-form`} saving={save.isPending} onClose={onClose}
      onDelete={person && !person.is_self ? () => setDeleting(true) : undefined} />
  );
  return (
    <ShellDialog open onClose={onClose} title={person ? t("person.edit", { name: person.name }) : t("person.new")} width={480} closeLabel={tc("close")} footer={footer}>
      <form id={`${id}-form`} className="form-stack" onSubmit={submit}>
        {error && <p className="err" role="alert">{error}</p>}
        <Field id={`${id}-name`} label={t("person.name")}>
          {(aria) => <input {...aria} className="field-control" maxLength={60} autoComplete="off" value={name} onChange={(event) => setName(event.target.value)} />}
        </Field>
        <Field id={`${id}-phone`} label={t("person.phone")} hint={t("person.phoneHint")}>
          {(aria) => <input {...aria} type="tel" className="field-control" maxLength={30} autoComplete="off" value={phone} onChange={(event) => setPhone(event.target.value)} />}
        </Field>
        <div role="group" aria-labelledby={`${id}-payments`} className="form-stack">
          <p id={`${id}-payments`} className="t-label">{t("person.payments")}</p>
          {payments.map((payment, index) => (
            <div key={index} className="form-stack sb-payment">
              <div className="sb-pair">
                <ProviderInput id={`${id}-provider-${index}`} value={payment.provider} onChange={(provider) => update(index, { provider })} />
                <Field id={`${id}-number-${index}`} label={t("send.number")}>
                  {(aria) => <input {...aria} className="field-control" inputMode="numeric" maxLength={40} autoComplete="off" value={payment.number} onChange={(event) => update(index, { number: event.target.value })} />}
                </Field>
              </div>
              <div className="sb-inline is-end">
                <Field id={`${id}-holder-${index}`} label={t("person.holder")} className="grow">
                  {(aria) => <input {...aria} className="field-control" maxLength={60} autoComplete="off" value={payment.holder} onChange={(event) => update(index, { holder: event.target.value })} />}
                </Field>
                {payments.length > 1 && (
                  <button type="button" className="ws-icon-btn" aria-label={t("person.removePayment", { number: String(index + 1) })}
                    onClick={() => setPayments((current) => current.filter((_, position) => position !== index))}>
                    <Icon name="trash" className="h-4 w-4" />
                  </button>
                )}
              </div>
            </div>
          ))}
          {payments.length < PAYMENT_LIMIT && (
            <button type="button" className="ws-btn ws-btn-quiet" onClick={() => setPayments((current) => [...current, NO_PAYMENT])}>
              <Icon name="plus" className="h-4 w-4" />
              {t("person.addPayment")}
            </button>
          )}
        </div>
      </form>
    </ShellDialog>
  );
}
