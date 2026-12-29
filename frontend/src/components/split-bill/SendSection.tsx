"use client";

import { useId, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { Field } from "@/components/workspace/Field";
import { SectionHeader } from "@/components/workspace/lists";
import { ErrorState, RadioSegments, Skeleton } from "@/components/workspace/primitives";
import { useToast } from "@/components/workspace/overlays";
import { useFormat } from "@/lib/format";
import { queryKeys } from "@/lib/queryKeys";
import { getMessages, getPeople, markOpened, savePerson, type Payment, type PersonMessage, type SplitBill, type SplitPerson } from "@/lib/splitBills";
import { PersonDialog } from "./PersonDialog";
import { ProviderInput } from "./ProviderInput";
import type { BillChange } from "./useBillEditor";

type Mode = "group" | "single";
const MODE_KEY = "splitBillSending";

function rememberedMode(): Mode {
  try {
    return window.localStorage.getItem(MODE_KEY) === "single" ? "single" : "group";
  } catch {
    return "group";
  }
}

/** Opens WhatsApp with the message filled in. The owner sends it there, so the page only says "opened". */
export function SendSection({ bill, settled, onChange }: { bill: SplitBill; settled: boolean; onChange: (step: BillChange) => void }) {
  const t = useTranslations("splitBill");
  const id = useId();
  const [mode, setMode] = useState<Mode>(rememberedMode);
  // An account typed but not stored would be missing from the message.
  const [accountOpen, setAccountOpen] = useState(false);
  const messages = useQuery({
    queryKey: queryKeys.splitBills.messages(bill.id, bill.version),
    queryFn: () => getMessages(bill.id),
    enabled: settled && bill.ready,
  });
  const people = useQuery({ queryKey: queryKeys.splitBills.people, queryFn: getPeople }).data?.people ?? [];
  const payer = people.find((person) => person.id === bill.payer_person_id);
  const choose = (next: Mode) => {
    setMode(next);
    try {
      window.localStorage.setItem(MODE_KEY, next);
    } catch {
      // Without storage the choice lasts until the page closes.
    }
  };
  // While a change is being saved the message would be the old one, so nothing can be opened yet.
  const ready = settled ? messages.data : undefined;

  return (
    <section id="split-send" aria-labelledby={`${id}-label`} tabIndex={-1} className="sb-send">
      <SectionHeader id={`${id}-label`} label={t("send.label")} />
      <Destination bill={bill} payer={payer} onChange={onChange} onOpen={setAccountOpen} />
      <RadioSegments label={t("send.mode")} value={mode} onChange={choose}
        options={[{ value: "group", label: t("send.group") }, { value: "single", label: t("send.single") }]} />
      {accountOpen && !bill.payments.length ? <p className="t-meta">{t("send.accountFirst")}</p> : messages.isError ? <ErrorState message={t("send.failed")} onRetry={() => void messages.refetch()} />
        : !ready ? <Skeleton className="h-11 w-full" />
          : mode === "group" ? <GroupMessage message={ready.group} /> : <PersonMessages bill={bill} messages={ready.people} people={people} />}
      <details className="capture-details">
        <summary className="t-meta">
          {t("send.preview")}
          <Icon name="chevron-down" className="capture-details-chev h-4 w-4" />
        </summary>
        <div className="form-stack">
          <RadioSegments label={t("send.language")} value={bill.message_language} onChange={(language) => onChange((current) => ({ ...current, message_language: language }))}
            options={[{ value: "id", label: t("send.indonesian") }, { value: "en", label: t("send.english") }]} />
          {ready && (mode === "group" ? [ready.group.text] : ready.people.map((person) => person.text)).map((text, index) => (
            <p key={index} className="sb-message" lang={bill.message_language}>{text}</p>
          ))}
        </div>
      </details>
    </section>
  );
}

function CopyButton({ text, label }: { text: string; label?: string }) {
  const t = useTranslations("splitBill");
  const { showToast } = useToast();
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      showToast(t("send.copied"));
    } catch {
      showToast(t("send.copyFailed"));
    }
  };
  return <button type="button" className="ws-btn" aria-label={label} onClick={() => void copy()}>{t("send.copy")}</button>;
}

function GroupMessage({ message }: { message: { text: string; link: string } }) {
  const t = useTranslations("splitBill");
  return (
    <div>
      <div className="sb-actions">
        <a className="ws-btn ws-btn-ink" href={message.link} target="_blank" rel="noreferrer">{t("send.whatsapp")}</a>
        <CopyButton text={message.text} />
      </div>
      <p className="t-meta sb-hint">{t("send.groupHint")}</p>
    </div>
  );
}

function PersonMessages({ bill, messages, people }: { bill: SplitBill; messages: PersonMessage[]; people: SplitPerson[] }) {
  const t = useTranslations("splitBill");
  const format = useFormat();
  const client = useQueryClient();
  const opened = useMutation({
    mutationFn: (person: string) => markOpened(bill.id, person),
    onSettled: () => client.invalidateQueries({ queryKey: queryKeys.splitBills.messages(bill.id, bill.version) }),
  });
  if (!messages.length) return <p className="t-meta">{t("send.nobody")}</p>;
  const next = messages.find((message) => message.link && !message.opened_at);
  return (
    <>
      <p className="t-meta">{t("send.singleHint")}</p>
      <ul>
        {messages.map((message) => (
          <li key={message.person_id} className="sb-send-row">
            <span className="sb-line-name">
              {message.name}
              {message.kind === "summary" && <span className="t-meta"> {t("send.summary")}</span>}
              {message.opened_at && <span className="t-meta"> {t("send.opened", { time: format.time(message.opened_at) })}</span>}
            </span>
            {message.link ? (
              <a className={message === next ? "ws-btn ws-btn-ink" : "ws-btn"} href={message.link} target="_blank" rel="noreferrer"
                aria-label={t(message.opened_at ? "send.openAgainFor" : "send.openFor", { name: message.name })}
                onClick={() => opened.mutate(message.person_id)}>
                {t(message.opened_at ? "send.openAgain" : "send.open")}
              </a>
            ) : (
              <PhoneForm person={people.find((person) => person.id === message.person_id)} />
            )}
            <CopyButton text={message.text} label={t("send.copyFor", { name: message.name })} />
          </li>
        ))}
      </ul>
    </>
  );
}

/** The one missing number, asked for where it is needed; copying works without it. */
function PhoneForm({ person }: { person: SplitPerson | undefined }) {
  const t = useTranslations("splitBill");
  const id = useId();
  const client = useQueryClient();
  const [phone, setPhone] = useState("");
  const save = useMutation({
    mutationFn: (known: SplitPerson) => savePerson(known.id, { name: known.name, phone, payments: known.payments }),
    onSuccess: () => client.invalidateQueries({ queryKey: queryKeys.splitBills.all }),
  });
  // Someone removed from the list has no number to save any more.
  if (!person) return null;
  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (phone.trim()) save.mutate(person);
  };
  return (
    <form className="sb-phone" onSubmit={submit}>
      <Field id={`${id}-phone`} label={t("send.phoneFor", { name: person.name })} error={save.error?.message}>
        {(aria) => (
          <div className="sb-inline">
            <input {...aria} type="tel" className="field-control" maxLength={30} autoComplete="off" enterKeyHint="done" value={phone} onChange={(event) => setPhone(event.target.value)} />
            <button type="submit" className="ws-btn" disabled={!phone.trim() || save.isPending}>{t("send.savePhone")}</button>
          </div>
        )}
      </Field>
    </form>
  );
}

/** Where the money goes: shown when known, asked for once when not. It is saved with the payer for the next bill. */
function Destination({ bill, payer, onChange, onOpen }: {
  bill: SplitBill;
  payer: SplitPerson | undefined;
  onChange: (step: BillChange) => void;
  /** Something is typed that is not stored yet. */
  onOpen: (open: boolean) => void;
}) {
  const t = useTranslations("splitBill");
  const id = useId();
  const client = useQueryClient();
  const [editing, setEditing] = useState(false);
  const [provider, setProvider] = useState("");
  const [number, setNumber] = useState("");
  const name = bill.payer_is_self ? t("me") : bill.payer_name ?? "";
  const setPayments = (payments: Payment[]) => onChange((current) => ({ ...current, payments }));
  const save = useMutation({
    mutationFn: (known: SplitPerson) => savePerson(known.id, {
      name: known.name, phone: known.phone ? `+${known.phone}` : null,
      payments: [{ provider: provider.trim(), number: number.trim(), holder: "" }],
    }),
    onSuccess: (person) => {
      setPayments(person.payments);
      type("", "");
      void client.invalidateQueries({ queryKey: queryKeys.splitBills.people });
    },
  });
  const submit = () => {
    if (payer && provider.trim() && number.trim() && !save.isPending) save.mutate(payer);
  };
  const type = (nextProvider: string, nextNumber: string) => {
    setProvider(nextProvider);
    setNumber(nextNumber);
    onOpen(Boolean(nextProvider.trim() || nextNumber.trim()));
  };
  if (!payer && !bill.payments.length) return null;
  const known = bill.payments.length ? (
    <div className="sb-destination">
      <div className="grow">
        <p className="t-meta">{t("send.to", { payer: name })}</p>
        {bill.payments.map((payment, index) => (
          <p key={index} className="t-strong">{[payment.provider, payment.number, payment.holder && `(${payment.holder})`].filter(Boolean).join(" ")}</p>
        ))}
      </div>
      {payer && <button type="button" className="ws-btn ws-btn-quiet" aria-haspopup="dialog" onClick={() => setEditing(true)}>{t("send.change")}</button>}
    </div>
  ) : payer && (
    <form className="form-stack" onSubmit={(event) => {
      event.preventDefault();
      submit();
    }} onBlur={(event) => {
      if (!event.currentTarget.contains(event.relatedTarget)) submit();
    }}>
      <p className="t-meta">{t("send.askPayment")}</p>
      <div className="sb-destination-form">
        <ProviderInput id={`${id}-provider`} value={provider} onChange={(value) => type(value, number)} />
        <Field id={`${id}-number`} label={t("send.number")} error={save.error?.message}>
          {(aria) => <input {...aria} className="field-control" inputMode="numeric" maxLength={40} autoComplete="off" enterKeyHint="done" value={number} onChange={(event) => type(provider, event.target.value)} />}
        </Field>
        <button type="submit" className="ws-btn" disabled={!provider.trim() || !number.trim() || save.isPending}>{t("send.savePayment")}</button>
      </div>
    </form>
  );
  return (
    <>
      {known}
      {editing && payer && <PersonDialog person={payer} onSaved={(person) => setPayments(person.payments)} onClose={() => setEditing(false)} />}
    </>
  );
}
