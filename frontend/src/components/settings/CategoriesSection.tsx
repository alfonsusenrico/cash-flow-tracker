"use client";

import { useTranslations } from "next-intl";
import { useCategoryManager } from "@/components/categories/CategoryManagerDialog";
import { SettingsSection } from "@/components/settings/SettingsSection";

/** Kategori (simplify-menus D4): the manager of Analisis's "Kelola kategori", on the page instead of in a dialog. */
export function CategoriesSection() {
  const t = useTranslations("analysis.manager");
  const { mode, title, body, actions } = useCategoryManager(true);
  return (
    <SettingsSection section="kategori">
      {mode === "list" ? (
        <>
          <div className="set-actions" role="group" aria-label={t("title")}>{actions}</div>
          {body}
        </>
      ) : (
        <section aria-label={title}>
          {body}
          <div className="set-actions mgr-page-actions">{actions}</div>
        </section>
      )}
    </SettingsSection>
  );
}
