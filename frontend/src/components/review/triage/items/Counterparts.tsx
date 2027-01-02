"use client";

import { useId, useState, type FormEvent } from "react";
import { useTranslations } from "next-intl";
import type { AccountOptionItem } from "@/components/ui/AccountSelectOptions";
import { isCreditAccountChoice, listCreditAccountChoices, listLiquidAccountChoices } from "@/lib/accountOptions";
import type { CompletionCandidate, ReviewItem } from "@/lib/review";
import { Answer, NestedAnswers } from "../Answers";
import { dateTime } from "../copy";
import type { ItemContext, SaveResult } from "../types";

/** What completing a one-sided transfer needs to know about the recorded side. */
export type TransferLeg = Pick<ReviewItem, "id" | "type">;

export interface Counterpart {
  id: string;
  label: string;
  /** A credit account: completing with it records a credit payment or a cash advance (add-credit-accounts D6). */
  credit: boolean;
}

/**
 * Liquid accounts and pockets the leg can pair with, then credit accounts; a parent that holds pockets is not
 * a counterpart. A leg on a credit account gets cash counterparts only: one credit account cannot pay another.
 */
export function counterpartChoices(accounts: AccountOptionItem[], excludeId: string): Counterpart[] {
  const credit = listCreditAccountChoices(accounts) as AccountOptionItem[];
  const legOnCredit = credit.some((account) => String(account.id ?? account.account_id) === excludeId);
  const listed = [...listLiquidAccountChoices(accounts), ...(legOnCredit ? [] : credit)] as AccountOptionItem[];
  const names = new Map(
    accounts
      .flatMap((account) => [account, ...(account.children ?? [])])
      .map((account) => [String(account.id ?? account.account_id), String(account.name ?? account.account_name ?? "")]),
  );
  return listed
    .filter((account) => !account.children?.length && !account.is_parent)
    .map((account) => {
      const id = String(account.id ?? account.account_id);
      const parent = account.parent_id ? names.get(String(account.parent_id)) : null;
      const name = String(account.name ?? account.account_name ?? "");
      return { id, label: parent ? `${parent} · ${name}` : name, credit: isCreditAccountChoice(account) };
    })
    .filter((choice) => choice.id !== excludeId);
}

/** The accounts without an answer of their own, in a select; nothing when there are none. */
export function OtherCounterpart({ accounts, outgoing, pending, onChoose }: {
  accounts: Counterpart[];
  outgoing: boolean;
  pending: boolean;
  onChoose: (accountId: string) => Promise<SaveResult>;
}) {
  const t = useTranslations("review.answer");
  const baseId = useId();
  const [chosen, setChosen] = useState("");
  const [missing, setMissing] = useState(false);
  if (accounts.length === 0) return null;

  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setMissing(!chosen);
    if (chosen) await onChoose(chosen);
  };

  return (
    <form onSubmit={submit} className="tj-other">
      <div className="field">
        <label htmlFor={`${baseId}-account`}>{outgoing ? t("otherTarget") : t("otherSource")}</label>
        <select
          id={`${baseId}-account`}
          className="border field-control"
          value={chosen}
          aria-invalid={missing ? true : undefined}
          aria-describedby={missing ? `${baseId}-error` : undefined}
          onChange={(event) => setChosen(event.target.value)}
        >
          <option value="">{t("chooseAccount")}</option>
          {accounts.filter((account) => !account.credit).map((account) => (
            <option key={account.id} value={account.id}>
              {account.label}
            </option>
          ))}
          {accounts.some((account) => account.credit) && (
            <optgroup label={t("credit")}>
              {accounts.filter((account) => account.credit).map((account) => (
                <option key={account.id} value={account.id}>
                  {account.label}
                </option>
              ))}
            </optgroup>
          )}
        </select>
        {missing && (
          <p id={`${baseId}-error`} className="err">
            {outgoing ? t("needTarget") : t("needSource")}
          </p>
        )}
      </div>
      <button type="submit" disabled={pending} className="ws-btn">
        {t("completeTransfer")}
      </button>
    </form>
  );
}

/** Rows already on the chosen account that may be the missing side: link one, or record a new side anyway. */
export function ExistingSides({ leg, candidates, ctx, onLink, onCreate }: {
  leg: TransferLeg;
  candidates: CompletionCandidate[] | undefined;
  ctx: ItemContext;
  onLink: (leg: TransferLeg, candidateId: string) => Promise<SaveResult>;
  onCreate: (leg: TransferLeg, accountId: string, createNew: boolean) => Promise<SaveResult>;
}) {
  const t = useTranslations("review.answer");
  const baseId = useId();
  if (!candidates?.length) return null;
  return (
    <NestedAnswers id={`${baseId}-candidates`} title={t("candidatesTitle")} note={<p className="t-meta tj-line">{t("candidatesNote")}</p>}>
      {candidates.map((candidate, index) => (
        <Answer
          key={candidate.id}
          n={index + 1}
          disabled={ctx.pending}
          label={t("link", { amount: ctx.money(candidate.amount) })}
          detail={[dateTime(ctx.words.format, candidate.date), candidate.category_name, candidate.name].filter(Boolean).join(" · ")}
          onClick={() => void onLink(leg, candidate.id)}
        />
      ))}
      <Answer
        n={candidates.length + 1}
        disabled={ctx.pending}
        label={t("recordNew")}
        detail={t("recordNewDetail")}
        onClick={() => void onCreate(leg, candidates[0].account_id, true)}
      />
    </NestedAnswers>
  );
}
