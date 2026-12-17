"use client";

import { useMemo, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { api } from "@/lib/api";
import { queryKeys } from "@/lib/queryKeys";
import { formatNumberWithDots } from "@/lib/utils";
import { Icon } from "@/components/ui/Icon";
import { MaskedMoney } from "@/components/workspace/money";
import { useToast } from "@/components/workspace/overlays";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { isCredit } from "./accountFacts";
import { useAccountText } from "./accountText";
import type { AccountItem } from "./types";

interface EligibleAccount {
  account: AccountItem;
  parentName: string | null;
}

interface BatchReconcileResponse {
  ok: boolean;
  reconciled_count: number;
  adjusted_count: number;
  matched_count: number;
}

function collectEligibleAccounts(accounts: AccountItem[]): EligibleAccount[] {
  const result: EligibleAccount[] = [];
  for (const account of accounts) {
    if (account.is_archived) continue;
    const activeChildren = (account.children ?? []).filter((child) => !child.is_archived);
    if (activeChildren.length > 0) {
      for (const child of activeChildren) {
        if (!isCredit(child) && child.investment_tracking_mode !== "amount") {
          result.push({ account: child, parentName: account.name });
        }
      }
      continue;
    }
    if (!isCredit(account) && account.investment_tracking_mode !== "amount") {
      result.push({ account, parentName: null });
    }
  }
  return result;
}

function parseDigits(raw: string): number | null {
  const digits = raw.replace(/[^0-9]/g, "");
  if (!digits) return null;
  const parsed = Number.parseInt(digits, 10);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null;
}

/**
 * Atomic multi-account balance update dialog (`POST /api/accounts/batch-reconcile`).
 * Submits only rows where the owner entered an actual balance, previews live variance per row,
 * and optionally records matched balance points in the same transaction.
 */
export function BatchReconcileDialog({
  open,
  accounts,
  onClose,
}: {
  open: boolean;
  accounts: AccountItem[];
  onClose: () => void;
}) {
  const { t, format } = useAccountText();
  const { showToast } = useToast();
  const queryClient = useQueryClient();

  const [values, setValues] = useState<Record<string, string>>({});
  const [notes, setNotes] = useState("");
  const [recordMatch, setRecordMatch] = useState(true);
  const [error, setError] = useState("");

  const eligible = useMemo(() => collectEligibleAccounts(accounts), [accounts]);
  const pendingItems = useMemo(() => {
    const items: { account_id: string; actual_balance: number }[] = [];
    for (const { account } of eligible) {
      const parsed = parseDigits(values[account.id] ?? "");
      if (parsed !== null) {
        items.push({ account_id: account.id, actual_balance: parsed });
      }
    }
    return items;
  }, [eligible, values]);

  const handleClose = () => {
    setValues({});
    setNotes("");
    setRecordMatch(true);
    setError("");
    onClose();
  };

  const mutation = useMutation({
    mutationFn: () =>
      api.post<BatchReconcileResponse>("/accounts/batch-reconcile", {
        items: pendingItems,
        notes: notes.trim() || null,
        record_match: recordMatch,
      }),
    onSuccess: (response) => {
      queryClient.invalidateQueries({ queryKey: queryKeys.accounts });
      queryClient.invalidateQueries({ queryKey: queryKeys.dashboard.all });
      queryClient.invalidateQueries({ queryKey: queryKeys.transactions.all });
      const toastText =
        response.adjusted_count > 0
          ? t("batchAdjust.toastDoneWithAdj", {
              count: response.reconciled_count,
              adjusted: response.adjusted_count,
            })
          : t("batchAdjust.toastDone", { count: response.reconciled_count });
      showToast(toastText);
      handleClose();
    },
    onError: (err: unknown) => {
      setError(err instanceof Error && err.message ? err.message : t("batchAdjust.failed"));
    },
  });

  const handleSubmit = (event: FormEvent) => {
    event.preventDefault();
    if (!pendingItems.length || mutation.isPending) return;
    setError("");
    mutation.mutate();
  };

  const setAmount = (accountId: string, raw: string) => {
    const digits = raw.replace(/[^0-9]/g, "");
    setValues((current) => ({
      ...current,
      [accountId]: digits ? formatNumberWithDots(digits) : "",
    }));
    if (error) setError("");
  };

  return (
    <ShellDialog
      open={open}
      onClose={handleClose}
      title={t("batchAdjust.title")}
      meta={t("batchAdjust.subtitle")}
      width={680}
      closeLabel={t("batchAdjust.close")}
      className="batch-rec"
      footer={
        <>
          <span className="batch-rec-foot-note tabular-nums" aria-live="polite">
            {pendingItems.length > 0
              ? t("batchAdjust.summaryCount", { count: pendingItems.length })
              : t("batchAdjust.summaryZero")}
          </span>
          <button type="button" className="ws-btn" onClick={handleClose} disabled={mutation.isPending}>
            {t("batchAdjust.cancel")}
          </button>
          <button
            type="submit"
            form="batch-reconcile-form"
            className="ws-btn ws-btn-accent"
            disabled={pendingItems.length === 0 || mutation.isPending}
          >
            {mutation.isPending ? t("batchAdjust.saving") : t("batchAdjust.save")}
          </button>
        </>
      }
    >
      <form id="batch-reconcile-form" onSubmit={handleSubmit} className="form-stack">
        {eligible.length === 0 ? (
          <p className="t-meta">{t("batchAdjust.empty")}</p>
        ) : (
          <div className="batch-rec-list">
            {eligible.map(({ account, parentName }) => {
              const label = parentName ? `${parentName} · ${account.name}` : account.name;
              const rawValue = values[account.id] ?? "";
              const parsed = parseDigits(rawValue);
              const diff = parsed === null ? null : parsed - account.balance;
              return (
                <div key={account.id} className="batch-rec-row">
                  <div className="batch-rec-info">
                    <span className="batch-rec-name">
                      <span>{label}</span>
                      {account.reconciliation_required && (
                        <span className="c-warning t-meta">
                          <Icon name="alert-triangle" className="mr-1 inline h-3.5 w-3.5 align-[-2px]" />
                          {t("tile.needsCheck")}
                        </span>
                      )}
                    </span>
                    <span className="t-meta">
                      {t("batchAdjust.recorded")}{" "}
                      <MaskedMoney text={format.money(account.balance)} className="tabular-nums" />
                    </span>
                  </div>
                  <div className="batch-rec-input-wrap">
                    <input
                      type="text"
                      inputMode="numeric"
                      className="field-control tabular-nums"
                      value={rawValue}
                      placeholder={t("batchAdjust.actualPlaceholder")}
                      aria-label={t("batchAdjust.actualLabel", { name: label })}
                      onChange={(event) => setAmount(account.id, event.target.value)}
                    />
                    {account.balance >= 0 && (
                      <button
                        type="button"
                        className="ws-btn ws-btn-quiet"
                        aria-label={t("batchAdjust.matchLabel", { name: label })}
                        onClick={() => setAmount(account.id, String(account.balance))}
                      >
                        {t("batchAdjust.matchButton")}
                      </button>
                    )}
                  </div>
                  <div className="batch-rec-diff tabular-nums">
                    {diff === null ? null : diff === 0 ? (
                      <span className="t-meta">{t("batchAdjust.matched")}</span>
                    ) : diff > 0 ? (
                      <span className="c-income">{t("batchAdjust.diffPlus", { amount: format.money(diff) })}</span>
                    ) : (
                      <span className="c-expense">
                        {t("batchAdjust.diffMinus", { amount: format.money(Math.abs(diff)) })}
                      </span>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        )}
        {eligible.length > 0 && (
          <>
            <div className="field">
              <label htmlFor="batch-reconcile-notes" className="flabel">
                {t("batchAdjust.notesLabel")}
              </label>
              <input
                id="batch-reconcile-notes"
                type="text"
                maxLength={500}
                className="field-control"
                value={notes}
                placeholder={t("batchAdjust.notesPlaceholder")}
                onChange={(event) => setNotes(event.target.value)}
              />
            </div>
            <label className="batch-rec-check">
              <input
                type="checkbox"
                checked={recordMatch}
                onChange={(event) => setRecordMatch(event.target.checked)}
              />
              <span>{t("batchAdjust.recordMatch")}</span>
            </label>
          </>
        )}
        {error && (
          <p role="alert" className="err">
            {error}
          </p>
        )}
      </form>
    </ShellDialog>
  );
}
