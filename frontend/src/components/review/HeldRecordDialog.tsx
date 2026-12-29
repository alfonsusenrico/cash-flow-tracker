"use client";

import { useEffect, useId, useState, type FormEvent } from "react";
import { useTranslations } from "next-intl";
import { bucketName } from "@/components/beranda/words";
import { parseAmountExpression } from "@/components/capture/amount";
import type { CategoriesState } from "@/components/review/CategoryDialog";
import { counterpartChoices } from "@/components/review/triage/items/MovementItems";
import type { SaveResult } from "@/components/review/triage/types";
import type { AccountOptionItem } from "@/components/ui/AccountSelectOptions";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { Segmented } from "@/components/workspace/primitives";
import { KAKEIBO_PILLARS } from "@/lib/kakeibo";
import type { HeldNotification } from "@/lib/review";
import { isMovementCategory } from "@/lib/systemCategories";
import { formatNumberWithDots } from "@/lib/utils";

const NAME_MAX_LENGTH = 160;
const FOLLOW_CATEGORY = "";

export interface HeldResolution {
  type: "expense" | "income";
  account_id: string;
  category_id: string;
  amount?: number;
  name?: string;
  kakeibo?: string;
}

type Missing = "account" | "category" | "amount";

/**
 * "Catat manual" for a held notification: the owner's type, account and category, sent to the companion's resolve
 * endpoint. The amount is asked only when the notification does not prove one; the server uses its own otherwise.
 */
export function HeldRecordDialog({ open, onClose, item, accounts, categories, onSave }: {
  open: boolean;
  onClose: () => void;
  item: HeldNotification;
  accounts: AccountOptionItem[];
  categories: CategoriesState;
  onSave: (resolution: HeldResolution) => Promise<SaveResult>;
}) {
  const t = useTranslations("review.dialog.held");
  const shared = useTranslations("review.dialog.category");
  const terms = useTranslations();
  const common = useTranslations("common");
  const formId = useId();
  const provenType = item.direction === "income" ? "income" : "expense";
  const [type, setType] = useState<"expense" | "income">(provenType);
  const [accountId, setAccountId] = useState("");
  const [categoryId, setCategoryId] = useState("");
  const [amount, setAmount] = useState("");
  const [name, setName] = useState("");
  const [pillar, setPillar] = useState(FOLLOW_CATEGORY);
  const [missing, setMissing] = useState<Missing[]>([]);
  const [failure, setFailure] = useState<string | null>(null);
  const [saving, setSaving] = useState(false);

  useEffect(() => {
    if (!open) return;
    setType(provenType);
    setAccountId("");
    setCategoryId("");
    setAmount("");
    setName("");
    setPillar(FOLLOW_CATEGORY);
    setMissing([]);
    setFailure(null);
  }, [open, provenType]);

  const asksAmount = item.amount === null;
  const accountChoices = counterpartChoices(accounts, "").filter((account) => !account.credit);
  const categoryChoices = categories.categories.filter(
    (category) => category.kind === type && !category.is_archived && !isMovementCategory(category.system_key),
  );
  const pillars = [
    { value: FOLLOW_CATEGORY, label: shared("followCategory") },
    ...KAKEIBO_PILLARS.map((entry) => ({ value: entry.value, label: bucketName(terms, entry.value) })),
  ];

  const submit = async (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    const entered = parseAmountExpression(amount);
    const unfilled: Missing[] = [];
    if (asksAmount && !entered) unfilled.push("amount");
    if (!accountId) unfilled.push("account");
    if (!categoryId) unfilled.push("category");
    setMissing(unfilled);
    setFailure(null);
    if (unfilled.length) {
      document.getElementById(`${formId}-${unfilled[0]}`)?.focus();
      return;
    }
    setSaving(true);
    const result = await onSave({
      type,
      account_id: accountId,
      category_id: categoryId,
      ...(asksAmount ? { amount: entered } : {}),
      ...(name.trim() ? { name: name.trim() } : {}),
      ...(type === "expense" && pillar ? { kakeibo: pillar } : {}),
    });
    setSaving(false);
    if (!result.saved) setFailure(result.error);
  };

  const invalid = (field: Missing) =>
    missing.includes(field) ? ({ "aria-invalid": true, "aria-describedby": `${formId}-${field}-error` } as const) : {};
  const error = (field: Missing) =>
    missing.includes(field) && (
      <p id={`${formId}-${field}-error`} className="err">
        {t(`need.${field}`)}
      </p>
    );

  return (
    <ShellDialog
      open={open}
      onClose={onClose}
      title={t("title")}
      width={560}
      closeLabel={common("close")}
      meta={t("hint")}
      footer={
        <>
          <button type="button" className="ws-btn" onClick={onClose}>
            {common("cancel")}
          </button>
          <button type="submit" form={formId} className="ws-btn ws-btn-ink" disabled={saving}>
            {saving ? shared("saving") : t("save")}
          </button>
          {failure && (
            <p role="alert" className="dlg-error t-meta c-expense">
              {failure}
            </p>
          )}
        </>
      }
    >
      <form id={formId} noValidate onSubmit={submit} className="form-stack">
        <div className="field">
          <span className="flabel" aria-hidden="true">
            {t("type")}
          </span>
          <Segmented
            label={t("type")}
            options={[
              { value: "expense", label: terms("terms.spending") },
              { value: "income", label: terms("terms.income") },
            ]}
            value={type}
            onChange={(next) => {
              setType(next);
              setCategoryId("");
            }}
          />
        </div>
        {asksAmount && (
          <div className="field">
            <label htmlFor={`${formId}-amount`}>{t("amount")}</label>
            <input
              id={`${formId}-amount`}
              className="border field-control tabular-nums"
              inputMode="numeric"
              autoComplete="off"
              value={amount}
              {...invalid("amount")}
              onChange={(event) => setAmount(formatNumberWithDots(event.target.value))}
            />
            {error("amount")}
          </div>
        )}
        <div className="field">
          <label htmlFor={`${formId}-account`}>{t("account")}</label>
          <select id={`${formId}-account`} className="border field-control" value={accountId} {...invalid("account")} onChange={(event) => setAccountId(event.target.value)}>
            <option value="">{terms("review.answer.chooseAccount")}</option>
            {accountChoices.map((account) => (
              <option key={account.id} value={account.id}>
                {account.label}
              </option>
            ))}
          </select>
          {error("account")}
        </div>
        <div className="field">
          <label htmlFor={`${formId}-category`}>{shared("category")}</label>
          <select id={`${formId}-category`} className="border field-control" value={categoryId} {...invalid("category")} onChange={(event) => setCategoryId(event.target.value)}>
            <option value="">{shared("choose")}</option>
            {categoryChoices.map((category) => (
              <option key={category.id} value={category.id}>
                {category.name}
              </option>
            ))}
          </select>
          {error("category")}
          {categories.failed && (
            <p className="err">
              {shared("loadError")}{" "}
              <button type="button" className="ws-linkbtn" onClick={categories.retry}>
                {common("tryAgain")}
              </button>
            </p>
          )}
        </div>
        {type === "expense" && (
          <div className="field">
            <span className="flabel" aria-hidden="true">
              {shared("pillar")}
            </span>
            <Segmented label={shared("pillar")} options={pillars} value={pillar} onChange={setPillar} />
          </div>
        )}
        <div className="field">
          <label htmlFor={`${formId}-name`}>{t("name")}</label>
          <input id={`${formId}-name`} className="border field-control" value={name} maxLength={NAME_MAX_LENGTH} onChange={(event) => setName(event.target.value)} />
        </div>
      </form>
    </ShellDialog>
  );
}
