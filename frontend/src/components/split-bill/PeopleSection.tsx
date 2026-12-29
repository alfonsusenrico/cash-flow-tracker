"use client";

import { useId, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { Field } from "@/components/workspace/Field";
import { SectionHeader } from "@/components/workspace/lists";
import { useToast } from "@/components/workspace/overlays";
import { queryKeys } from "@/lib/queryKeys";
import { getPeople, savePerson, withMember, withoutMember, withPayer, type SplitBill, type SplitPerson } from "@/lib/splitBills";
import { PersonChip } from "./PersonChip";
import type { BillChange } from "./useBillEditor";

/** How many people are offered before typing; typing a name finds the rest. */
const OFFERED = 8;

/** Who shares the bill and who paid it: the last group in one tap, a saved person in one, a new one by name. */
export function PeopleSection({ bill, onChange }: { bill: SplitBill; onChange: (step: BillChange) => void }) {
  const t = useTranslations("splitBill");
  const id = useId();
  const client = useQueryClient();
  const { showToast } = useToast();
  const [typed, setTyped] = useState("");
  const saved = useQuery({ queryKey: queryKeys.splitBills.people, queryFn: getPeople }).data;
  const people = saved?.people ?? [];
  const inBill = new Set(bill.members.map((member) => member.person_id));
  const label = (person: { name: string; is_self: boolean }) => (person.is_self ? t("me") : person.name);

  const recent = (saved?.recent ?? []).map((personId) => people.find((person) => person.id === personId)).filter((person) => person !== undefined);
  const missing = recent.filter((person) => !inBill.has(person.id));
  const wanted = typed.trim().toLocaleLowerCase();
  const others = people.filter((person) => !inBill.has(person.id));
  const found = others.filter((person) => label(person).toLocaleLowerCase().includes(wanted));
  const offered = wanted ? found : [...missing, ...others.filter((person) => !missing.includes(person))].slice(0, OFFERED);

  const add = useMutation({
    mutationFn: (name: string) => savePerson(null, { name, phone: null, payments: [] }),
    onSuccess: (person) => {
      void client.invalidateQueries({ queryKey: queryKeys.splitBills.people });
      onChange((current) => withMember(current, person));
    },
    onError: (error: Error) => showToast(error.message),
  });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    if (!wanted || add.isPending) return;
    const known = people.find((person) => person.name.toLocaleLowerCase() === wanted);
    if (known) onChange((current) => withMember(current, known));
    else add.mutate(typed.trim());
    setTyped("");
  };
  const toggle = (person: SplitPerson) => {
    onChange((current) => (inBill.has(person.id) ? withoutMember(current, person.id) : withMember(current, person)));
    setTyped("");
  };
  // Someone removed from the list may still be in this bill, or have paid it.
  const payer = people.find((person) => person.id === bill.payer_person_id);

  return (
    <section aria-labelledby={`${id}-label`}>
      <SectionHeader id={`${id}-label`} label={t("people.label")} />
      <div className="sb-chips" role="group" aria-labelledby={`${id}-label`}>
        {bill.members.map((member) => (
          <PersonChip key={member.person_id} pressed onClick={() => onChange((current) => withoutMember(current, member.person_id))}>
            {label(member)}
          </PersonChip>
        ))}
        {!wanted && missing.length > 1 && (
          <button type="button" className="sb-chip" onClick={() => onChange((current) => missing.reduce(withMember, current))}>
            <Icon name="users" className="h-4 w-4" />
            {t("people.lastGroup", { names: missing.map(label).join(", ") })}
          </button>
        )}
        {offered.map((person) => (
          <PersonChip key={person.id} pressed={false} onClick={() => toggle(person)}>{label(person)}</PersonChip>
        ))}
      </div>
      <div className="sb-people">
        <form onSubmit={submit}>
          <Field id={`${id}-name`} label={t("people.input")}>
            {(aria) => (
              <div className="sb-inline">
                <input {...aria} className="field-control" value={typed} maxLength={60} autoComplete="off" enterKeyHint="done"
                  onChange={(event) => setTyped(event.target.value)} />
                <button type="submit" className="ws-btn" disabled={!wanted || add.isPending}>{t("people.add")}</button>
              </div>
            )}
          </Field>
        </form>
        <Field id={`${id}-payer`} label={t("people.payer")}>
          {(aria) => (
            <select {...aria} className="field-control ws-select" value={bill.payer_person_id ?? ""}
              onChange={(event) => {
                const person = people.find((candidate) => candidate.id === event.target.value);
                if (person) onChange((current) => withPayer(current, person));
              }}>
              {!payer && <option value={bill.payer_person_id ?? ""}>{bill.payer_name ?? ""}</option>}
              {people.map((person) => <option key={person.id} value={person.id}>{label(person)}</option>)}
            </select>
          )}
        </Field>
      </div>
    </section>
  );
}
