"use client";

import { useEffect, useRef, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { AmountInput } from "@/components/ui/AmountInput";
import type { AccountItem } from "@/components/accounts/types";
import { useAccountOptionLabels } from "@/components/transactions/rows";
import { AccountSelectOptions } from "@/components/ui/AccountSelectOptions";
import { Field } from "@/components/workspace/Field";
import { ListRow } from "@/components/workspace/lists";
import { MaskedMoney, useMoney } from "@/components/workspace/money";
import { useSaveDone } from "@/components/workspace/saveDone";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { api } from "@/lib/api";
import { useFormat } from "@/lib/format";
import { FieldError, useFormProblem } from "@/lib/formProblem";
import { queryKeys } from "@/lib/queryKeys";
import { useSubmissionIntent } from "@/lib/submissionIntent";
import { formatNumberWithDots, parseNumberFromDots } from "@/lib/utils";
import type { ObligationItem } from "./types";

/** The note a manual payment is stored with; it is data, so it stays as the server has always received it. */
const STORED_PAYMENT_NOTE = "Bayar tagihan: ";

interface Candidate {
  id: string;
  amount: number;
  date: string;
  notes: string | null;
  merchant: string | null;
  account_name: string;
  exact_amount: boolean;
}

/**
 * "Pembayaran: {name}": the recorded spending that may be this debt's payment, each linked only when the owner
 * chooses it. Recording a new payment is a view of its own, so its button can never stand for a payment that is
 * already in the list. Without anything to link the new payment's form opens directly.
 */
export function DebtPaymentDialog({ debt, accounts, onClose }: { debt: ObligationItem; accounts: AccountItem[]; onClose: () => void }) {
  const t = useTranslations("goals.pay");
  const tc = useTranslations("common");
  const format = useFormat();
  const masked = useMoney();
  const accountLabels = useAccountOptionLabels();
  const qc = useQueryClient();
  const [account, setAccount] = useState("");
  const [amount, setAmount] = useState(debt.minimum_payment ? formatNumberWithDots(debt.minimum_payment) : "");
  const [choosesRecord, setChoosesRecord] = useState(false);
  const problem = useFormProblem({ account: "obligation-payment-account", amount: "obligation-payment-amount" });
  const saved = useSaveDone(onClose);
  const intent = useSubmissionIntent();
  const heading = useRef<HTMLHeadingElement>(null);

  const candidatesQuery = useQuery<{ match_state: "none" | "single" | "ambiguous"; window_days: number; candidates: Candidate[] }>({
    queryKey: ["obligations", "payment-candidates", debt.id],
    queryFn: () => api.get(`/obligations/${debt.id}/payment-candidates`),
  });
  const data = candidatesQuery.data;
  const records = choosesRecord || data?.candidates.length === 0;
  const done = () => {
    qc.invalidateQueries({ queryKey: queryKeys.obligations });
    qc.invalidateQueries({ queryKey: queryKeys.dashboard.all });
    saved();
  };
  const link = useMutation({
    mutationFn: (transactionId: string) => api.post(`/obligations/${debt.id}/payments`, { transaction_id: transactionId }),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: queryKeys.transactions.all });
      done();
    },
    onError: (failure: Error) => problem.show(failure, t("linkFailed")),
  });
  const record = useMutation({
    mutationFn: async () => {
      const value = parseNumberFromDots(amount);
      if (value <= 0) throw new FieldError("amount", t("invalid"));
      const source = account || accounts[0]?.id;
      if (!source) throw new FieldError("account", t("chooseAccount"));
      const payment = {
        account_id: source,
        type: "expense",
        amount: value,
        obligation_id: debt.id,
        notes: `${STORED_PAYMENT_NOTE}${debt.name}`,
      };
      const { retryId, startedAt } = intent.claim(payment);
      return api.post("/transactions", { ...payment, date: startedAt, idempotency_key: retryId });
    },
    onSuccess: () => {
      intent.reset();
      qc.invalidateQueries({ queryKey: queryKeys.accounts });
      qc.invalidateQueries({ queryKey: queryKeys.transactions.all });
      done();
    },
    onError: (failure: Error) => problem.show(failure, t("failed")),
  });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    problem.clear();
    if (!record.isPending) record.mutate();
  };
  const show = (next: boolean) => {
    problem.clear();
    setChoosesRecord(next);
  };
  // The view that was asked for replaces the one with the button, so focus moves to its heading.
  const switched = useRef(false);
  useEffect(() => {
    if (switched.current) heading.current?.focus();
    switched.current = true;
  }, [choosesRecord]);

  const candidateText = (candidate: Candidate) =>
    `${format.shortDateAt(candidate.date)} · ${masked(candidate.amount)} · ${candidate.merchant || candidate.notes || candidate.account_name}`;
  const candidateMeta = (candidate: Candidate) => (candidate.exact_amount ? `${candidate.account_name} · ${t("exact")}` : candidate.account_name);

  const footer = records ? (
    <>
      {choosesRecord && (
        <button type="button" className="ws-btn ws-btn-quiet" onClick={() => show(false)}>
          {t("back")}
        </button>
      )}
      <span className="grow" />
      <button type="button" className="ws-btn" onClick={onClose}>
        {tc("cancel")}
      </button>
      <button type="submit" form="debt-payment-form" className="ws-btn ws-btn-ink" disabled={record.isPending}>
        {record.isPending ? t("recording") : t("record")}
      </button>
    </>
  ) : (
    <>
      <button type="button" className="ws-btn ws-btn-quiet" onClick={() => show(true)}>
        {t("recordNew")}
      </button>
      <span className="grow" />
      <button type="button" className="ws-btn" onClick={onClose}>
        {tc("cancel")}
      </button>
    </>
  );

  return (
    <ShellDialog open onClose={onClose} title={t("title", { name: debt.name })} width={560} closeLabel={tc("close")} className="tg-dialog" footer={footer}>
      {problem.form && (
        <p role="alert" className="form-alert">
          {problem.form}
        </p>
      )}
      {records ? (
        <form id="debt-payment-form" className="form-stack tg-pay-part" noValidate onSubmit={submit} aria-labelledby="debt-payment-manual">
          <h3 ref={heading} tabIndex={-1} id="debt-payment-manual" className="t-label">
            {t("recordNew")}
          </h3>
          <p className="t-meta">{choosesRecord ? t("recordNote") : t("none")}</p>
          <div className="form-grid">
            <Field id="obligation-payment-account" label={t("from")} error={problem.of("account")}>
              {(aria) => (
                <select {...aria} name="account_id" value={account} onChange={(event) => setAccount(event.target.value)} className="field-control">
                  <AccountSelectOptions accounts={accounts} formatBalance={masked} allowParentSelection labels={accountLabels} />
                </select>
              )}
            </Field>
            <Field id="obligation-payment-amount" label={t("amount")} error={problem.of("amount")}>
              {(aria) => <AmountInput {...aria} name="amount" value={amount} onValue={setAmount} className="field-control tabular-nums" />}
            </Field>
          </div>
        </form>
      ) : (
        <section aria-labelledby="debt-payment-candidates" className="tg-pay-part">
          <h3 ref={heading} tabIndex={-1} id="debt-payment-candidates" className="t-label">
            {t("linkTitle")}
          </h3>
          <p className="t-meta">{t("linkRule", { days: data?.window_days ?? 45 })}</p>
          {candidatesQuery.isError && (
            <p role="alert" className="t-body c-warning">
              {t("loadFailed")}
            </p>
          )}
          {candidatesQuery.isLoading && (
            <p role="status" className="t-body muted">
              {t("loading")}
            </p>
          )}
          {data?.match_state === "ambiguous" && <p className="t-body c-warning">{t("ambiguous")}</p>}
          {data && (
            <ul className="list">
              {data.candidates.map((candidate) => (
                <li key={candidate.id}>
                  <ListRow
                    time={format.shortDateAt(candidate.date)}
                    timeIsDate
                    title={candidate.merchant || candidate.notes || candidate.account_name}
                    meta={candidateMeta(candidate)}
                    phoneMeta={`${format.shortDateAt(candidate.date)} · ${candidateMeta(candidate)}`}
                    amount={<MaskedMoney text={format.money(candidate.amount)} className="t-amt" />}
                    actions={
                      <button
                        type="button"
                        className={candidate.exact_amount ? "ws-btn ws-btn-sm ws-btn-ink" : "ws-btn ws-btn-sm"}
                        disabled={link.isPending}
                        aria-label={t("linkLabel", { candidate: candidateText(candidate) })}
                        onClick={() => link.mutate(candidate.id)}
                      >
                        {t("link")}
                      </button>
                    }
                  />
                </li>
              ))}
            </ul>
          )}
        </section>
      )}
    </ShellDialog>
  );
}
