import { useCallback } from "react";
import { useTranslations } from "next-intl";
import { useToast } from "./overlays";
import { useWhileMounted } from "@/lib/whileMounted";

/**
 * What a form does once its save answered: `onSaved`, which closes it. When the owner closed it before that, a
 * message says so and `onLate` runs instead, as `onSaved` would close the dialog they opened since.
 */
export function useSaveDone(onSaved: () => void, onLate?: () => void): () => void {
  const t = useTranslations("common");
  const { showToast } = useToast();
  const { run, isMounted } = useWhileMounted(onSaved);
  return useCallback(() => {
    if (isMounted()) {
      run();
      return;
    }
    onLate?.();
    showToast(t("savedAfterClosing"));
  }, [isMounted, onLate, run, showToast, t]);
}
