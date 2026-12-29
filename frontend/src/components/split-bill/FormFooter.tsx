"use client";

import { useTranslations } from "next-intl";

export function FormFooter({ form, onClose, onDelete, saving = false }: {
  form: string;
  onClose: () => void;
  onDelete?: () => void;
  saving?: boolean;
}) {
  const t = useTranslations("splitBill");
  return (
    <>
      {onDelete && <button type="button" className="ws-btn ws-btn-quiet c-expense" onClick={onDelete}>{t("form.delete")}</button>}
      <span className="grow" />
      <button type="button" className="ws-btn" onClick={onClose}>{t("form.cancel")}</button>
      <button type="submit" form={form} className="ws-btn ws-btn-ink" disabled={saving}>{t("form.save")}</button>
    </>
  );
}
