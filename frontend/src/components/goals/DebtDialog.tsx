"use client";

import { useRef, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { AmountInput } from "@/components/ui/AmountInput";
import { Field } from "@/components/workspace/Field";
import { ProgressBar } from "@/components/workspace/figures";
import { MaskedMoney } from "@/components/workspace/money";
import { useSaveDone } from "@/components/workspace/saveDone";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { api, ApiError } from "@/lib/api";
import { useFormat } from "@/lib/format";
import { FieldError, useFormProblem } from "@/lib/formProblem";
import { queryKeys } from "@/lib/queryKeys";
import { formatNumberWithDots, parseNumberFromDots } from "@/lib/utils";
import type { ObligationItem } from "./types";

type DebtField = "name" | "total" | "remaining" | "due";

const FIELD_IDS: Record<DebtField, string> = {
  name: "obligation-name",
  total: "obligation-total",
  remaining: "obligation-remaining",
  due: "obligation-due-date",
};

/** The field a server error points at by its code or message; none when it names no field. */
function fieldOf(failure: Error): DebtField | undefined {
  if (failure instanceof FieldError) return undefined;
  const code = failure instanceof ApiError && typeof failure.detail !== "string" ? failure.detail.code ?? "" : "";
  const text = `${code} ${failure.message}`.toLowerCase();
  if (text.includes("remaining") || text.includes("sisa")) return "remaining";
  if (text.includes("total")) return "total";
  if (text.includes("due") || text.includes("date") || text.includes("tempo")) return "due";
  return undefined;
}

/**
 * "Ubah utang" and "Tambah utang" (apply-markas-target D9, D19): a 560 px dialog with what is left and the paid bar,
 * the lifecycle note of a paid-off debt, today's debt form and validation (focus on the failing field), "Kaitkan
 * atau catat pembayaran" for an active debt, and "Arsipkan" confirmed in the footer. Requests are today's.
 */
export function DebtDialog({
  debt,
  onClose,
  onPay,
  onArchived,
}: {
  debt: ObligationItem | null;
  onClose: () => void;
  onPay: (debt: ObligationItem) => void;
  /** Called once the archive is confirmed, before the dialog closes, so focus can go to the list. */
  onArchived?: () => void;
}) {
  const t = useTranslations("goals");
  const tc = useTranslations("common");
  const format = useFormat();
  const qc = useQueryClient();
  const [name, setName] = useState(debt?.name ?? "");
  const [total, setTotal] = useState(debt ? formatNumberWithDots(debt.total_amount) : "");
  const [remaining, setRemaining] = useState(debt ? formatNumberWithDots(debt.remaining_amount) : "");
  const [due, setDue] = useState(debt?.due_date ?? "");
  const [minimum, setMinimum] = useState(debt?.minimum_payment ? formatNumberWithDots(debt.minimum_payment) : "");
  const [notes, setNotes] = useState(debt?.notes ?? "");
  const problem = useFormProblem(FIELD_IDS);
  const saved = useSaveDone(onClose);
  const [confirmArchive, setConfirmArchive] = useState(false);
  const archiveButton = useRef<HTMLButtonElement>(null);

  const totalValue = parseNumberFromDots(total);
  const remainingValue = remaining.trim() ? parseNumberFromDots(remaining) : totalValue;
  const exceeds = Boolean(remaining.trim()) && totalValue > 0 && remainingValue > totalValue;
  const paidOff = debt !== null && (debt.is_archived || debt.remaining_amount <= 0);

  const save = useMutation({
    mutationFn: async () => {
      const trimmed = name.trim();
      if (!trimmed) throw new FieldError("name", t("debtForm.nameRequired"));
      if (totalValue <= 0) throw new FieldError("total", t("debtForm.totalPositive"));
      const left = remaining ? parseNumberFromDots(remaining) : totalValue;
      const minPay = minimum ? parseNumberFromDots(minimum) : null;
      if (left < 0) throw new FieldError("remaining", t("debtForm.remainingNegative"));
      if (left > totalValue) throw new FieldError("remaining", t("debtForm.remainingOverTotal"));
      const body = { name: trimmed, total_amount: totalValue, remaining_amount: left, minimum_payment: minPay, notes: notes.trim() || null };
      return debt
        ? api.patch(`/obligations/${debt.id}`, { ...body, due_date: due || "" })
        : api.post("/obligations", { ...body, due_date: due || null });
    },
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: queryKeys.obligations });
      qc.invalidateQueries({ queryKey: queryKeys.dashboard.all });
      saved();
    },
    onError: (failure: Error) => problem.show(failure, t("debtForm.failed"), fieldOf(failure)),
  });
  const archive = useMutation({
    mutationFn: (id: string) => api.del(`/obligations/${id}`),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: queryKeys.obligations });
      qc.invalidateQueries({ queryKey: queryKeys.dashboard.all });
    },
  });
  const submit = (event: FormEvent) => {
    event.preventDefault();
    problem.clear();
    save.mutate();
  };

  const footer = confirmArchive && debt ? (
    <>
      <p className="grow-text t-body" role="alert">
        {t("debtForm.archiveConfirm", { name: debt.name })}
      </p>
      <button
        type="button"
        className="ws-btn"
        autoFocus
        onClick={() => {
          setConfirmArchive(false);
          requestAnimationFrame(() => archiveButton.current?.focus());
        }}
      >
        {t("dialog.cancel")}
      </button>
      <button
        type="button"
        className="ws-btn ws-btn-danger"
        onClick={() => {
          archive.mutate(debt.id);
          onArchived?.();
          onClose();
        }}
      >
        {t("dialog.archiveYes")}
      </button>
    </>
  ) : (
    <>
      {debt && (
        <button ref={archiveButton} type="button" className="ws-btn ws-btn-quiet c-expense" onClick={() => setConfirmArchive(true)}>
          {t("dialog.archive")}
        </button>
      )}
      <span className="grow" />
      <button type="button" className="ws-btn" onClick={onClose}>
        {t("dialog.cancel")}
      </button>
      <button type="submit" form="debt-form" className="ws-btn ws-btn-ink" disabled={save.isPending}>
        {save.isPending ? t("dialog.saving") : t("dialog.save")}
      </button>
    </>
  );
  const amountPlaceholder = (value: number) => t("debtForm.amountPlaceholder", { amount: format.integer(value) });
  const dueLine = (() => {
    if (!debt || paidOff) return null;
    if (debt.due_date && debt.minimum_payment != null) return t.rich("debtForm.dueLine", { date: format.yearDate(debt.due_date), amount: () => <MaskedMoney text={format.money(debt.minimum_payment!)} /> });
    if (debt.due_date) return t("debtForm.dueOnly", { date: format.yearDate(debt.due_date) });
    if (debt.minimum_payment != null) return t.rich("debtForm.minimumOnly", { amount: () => <MaskedMoney text={format.money(debt.minimum_payment!)} /> });
    return null;
  })();

  return (
    <ShellDialog
      open
      onClose={onClose}
      title={debt ? t("debtForm.editTitle") : t("debtForm.newTitle")}
      meta={debt?.name}
      width={560}
      closeLabel={tc("close")}
      className="tg-dialog"
      footer={footer}
    >
      {debt && (
        <div className="dlg-fig">
          <span className="t-label">{paidOff ? t("debtForm.paidOff") : t("debtForm.left")}</span>
          <p>
            <MaskedMoney text={format.money(debt.remaining_amount)} className="t-fig-l" />{" "}
            <span className="t-meta">
              {t.rich("debtForm.ofPaid", { total: () => <MaskedMoney text={format.money(debt.total_amount)} />, pct: String(Math.max(0, Math.round(debt.payoff_percentage))) })}
            </span>
          </p>
          <ProgressBar value={debt.payoff_percentage} max={100} thick color="var(--text)" />
          {paidOff ? <p className="t-meta">{t("debtForm.lifecycle")}</p> : dueLine && <p className="t-meta">{dueLine}</p>}
        </div>
      )}
      <form id="debt-form" className="form-stack" noValidate onSubmit={submit}>
        {problem.form && (
          <p role="alert" className="form-alert">
            {problem.form}
          </p>
        )}
        {!debt && <p className="t-body muted">{t("debtForm.intro")}</p>}
        <div className="form-grid">
          <Field id="obligation-name" label={t("debtForm.name")} error={problem.of("name")} className="full-row">
            {(aria) => (
              <input {...aria} name="name" type="text" value={name} onChange={(event) => setName(event.target.value)}
                placeholder={t("debtForm.namePlaceholder")} className="field-control" />
            )}
          </Field>
          <Field id="obligation-total" label={t("debtForm.total")} error={problem.of("total")}>
            {(aria) => (
              <AmountInput {...aria} name="total_amount" value={total}
                onValue={setTotal} placeholder={amountPlaceholder(15_000_000)}
                className="field-control tabular-nums" />
            )}
          </Field>
          <Field id="obligation-remaining" label={t("debtForm.remaining")} hint={t("debtForm.remainingHint")} error={exceeds ? t("debtForm.remainingOverTotal") : problem.of("remaining")}>
            {(aria) => (
              <AmountInput {...aria} name="remaining_amount" value={remaining}
                onValue={setRemaining} className="field-control tabular-nums" />
            )}
          </Field>
          {totalValue > 0 && !exceeds && (
            <p role="status" className="t-meta full-row">
              {t.rich("debtForm.paidPreview", { paid: () => <MaskedMoney text={format.money(Math.max(0, totalValue - remainingValue))} />, left: () => <MaskedMoney text={format.money(remainingValue)} /> })}
            </p>
          )}
          <Field id="obligation-minimum-payment" label={t("debtForm.minimum")}>
            {(aria) => (
              <AmountInput {...aria} name="minimum_payment" value={minimum}
                onValue={setMinimum} placeholder={amountPlaceholder(1_000_000)}
                className="field-control tabular-nums" />
            )}
          </Field>
          <Field id="obligation-due-date" label={t("debtForm.due")} error={problem.of("due")}>
            {(aria) => <input {...aria} name="due_date" type="date" value={due} onChange={(event) => setDue(event.target.value)} className="field-control" />}
          </Field>
          <Field id="obligation-notes" label={t("debtForm.notes")} className="full-row">
            {(aria) => <textarea {...aria} name="notes" rows={2} value={notes} onChange={(event) => setNotes(event.target.value)} className="field-control tg-notes" />}
          </Field>
        </div>
        {debt && !paidOff && (
          <button type="button" className="ws-btn" aria-haspopup="dialog" onClick={() => onPay(debt)}>
            {t("debtForm.payEntry")}
          </button>
        )}
      </form>
    </ShellDialog>
  );
}
