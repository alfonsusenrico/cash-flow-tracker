"use client";

import { useState } from "react";
import { useTranslations } from "next-intl";

/** The first load failed: a message instead of an empty page. It recovers through the same query, without a reload. */
export function ConnectionFailure({ onRetry }: { onRetry: () => Promise<unknown> }) {
  const t = useTranslations();
  const [retrying, setRetrying] = useState(false);

  const retry = async () => {
    if (retrying) return;
    setRetrying(true);
    await onRetry();
    setRetrying(false);
  };

  return (
    <main className="conn-failure">
      <div role="alert">
        <h1 className="t-dtitle">{t("shell.connection.unreachable")}</h1>
        <p className="t-body muted">{t("shell.connection.opensByItself")}</p>
      </div>
      {/* Not `disabled`: the button would lose keyboard focus while the retry runs. */}
      <button type="button" className="ws-btn ws-btn-accent" aria-disabled={retrying} onClick={() => void retry()}>
        {retrying ? t("shell.connection.checking") : t("common.tryAgain")}
      </button>
    </main>
  );
}

/** The check fails on a loaded page: one quiet line over the page. The region stays mounted so it is announced. */
export function ConnectionNotice({ visible }: { visible: boolean }) {
  const t = useTranslations("shell.connection");
  return (
    <div role="status" aria-live="polite" className="conn-notice">
      {visible && <p>{t("checkingAgain")}</p>}
    </div>
  );
}
