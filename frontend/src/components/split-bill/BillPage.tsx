"use client";

import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { PageActions, usePageHeader } from "@/components/workspace/context";
import { Field } from "@/components/workspace/Field";
import { Panel } from "@/components/workspace/lists";
import { useToast } from "@/components/workspace/overlays";
import { ErrorState, Skeleton } from "@/components/workspace/primitives";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { useFormat } from "@/lib/format";
import { queryKeys } from "@/lib/queryKeys";
import { deleteBill, type SplitBill } from "@/lib/splitBills";
import { CommitInput } from "./CommitInput";
import { ItemsSection } from "./ItemsSection";
import { PeopleSection } from "./PeopleSection";
import { PhotosSection } from "./PhotosSection";
import { SendSection } from "./SendSection";
import { SharesSection } from "./SharesSection";
import { useBillEditor, type SaveState } from "./useBillEditor";

/**
 * One bill on one page (split-bill D9): photos, people, items, shares, sending. It has a usable result from the
 * start, so every part below the photo is only there to be corrected.
 */
export function BillPage({ id, takePhotos, onBack }: { id: string; takePhotos: (id: string) => File[]; onBack: () => void }) {
  const t = useTranslations("splitBill");
  const client = useQueryClient();
  const { showToast } = useToast();
  const editor = useBillEditor(id);
  const { bill, change, settled } = editor;
  const [reading, setReading] = useState(false);
  const [deleting, setDeleting] = useState(false);
  usePageHeader({ title: bill ? bill.title || t("untitled") : t("bill.title"), subtitle: "" });
  const back = useRef<HTMLButtonElement>(null);
  // The list and its focused row are gone, so the keyboard starts at the top of the bill.
  useEffect(() => back.current?.focus({ preventScroll: true }), []);

  const remove = useMutation({
    mutationFn: () => deleteBill(id),
    onSuccess: () => {
      void client.invalidateQueries({ queryKey: queryKeys.splitBills.list });
      showToast(t("bill.deleted"));
      onBack();
    },
    onError: (error: Error) => showToast(error.message),
  });

  return (
    <div className="sb-page">
      <PageActions more={bill ? [{ key: "delete", label: t("bill.delete"), icon: "trash", onSelect: () => setDeleting(true) }] : []} />
      <div className="sb-top">
        <button ref={back} type="button" className="ws-btn ws-btn-quiet" onClick={onBack}>
          <Icon name="chevron-left" className="h-4 w-4" />
          {t("page.back")}
        </button>
        <SaveNote state={editor.state} settled={settled} onRetry={() => void editor.retry()} onReload={() => void editor.reload()} />
      </div>
      {!bill && editor.query.isError && <ErrorState message={t("bill.missing")} onRetry={() => void editor.query.refetch()} />}
      {!bill && !editor.query.isError && (
        <section aria-label={t("bill.loading")} aria-busy="true"><Skeleton className="h-16 w-full" /></section>
      )}
      {bill && (
        <>
          <div className="cols">
            <div className="stack sb-main">
              <div>
                <Heading bill={bill} onChange={change} />
                <PhotosSection bill={bill} run={editor.run} takePhotos={takePhotos} onReading={setReading} />
              </div>
              <PeopleSection bill={bill} onChange={change} />
              <ItemsSection bill={bill} reading={reading} settled={settled} onChange={change} />
            </div>
            <Panel label={t("shares.label")}>
              <SharesSection bill={bill} settled={settled} onChange={change} run={editor.run} />
              {bill.ready && <SendSection bill={bill} settled={settled} onChange={change} />}
            </Panel>
          </div>
          {bill.ready && <TotalsBar bill={bill} />}
        </>
      )}
      {deleting && (
        <ShellDialog open onClose={() => setDeleting(false)} title={t("bill.delete")} width={440} closeLabel={t("form.cancel")}
          footer={(
            <>
              <button type="button" className="ws-btn" onClick={() => setDeleting(false)}>{t("form.cancel")}</button>
              <button type="button" className="ws-btn ws-btn-danger" disabled={remove.isPending} onClick={() => remove.mutate()}>{t("bill.deleteYes")}</button>
            </>
          )}>
          <p className="t-body">{t("bill.deleteConfirm")}</p>
        </ShellDialog>
      )}
    </div>
  );
}

function Heading({ bill, onChange }: { bill: SplitBill; onChange: ReturnType<typeof useBillEditor>["change"] }) {
  const t = useTranslations("splitBill");
  return (
    <div className="sb-heading">
      <Field id="split-title" label={t("bill.name")}>
        {(aria) => (
          <CommitInput {...aria} className="field-control" maxLength={120} autoComplete="off" enterKeyHint="done" placeholder={t("bill.namePlaceholder")}
            value={bill.title} onCommit={(title) => onChange((current) => ({ ...current, title: title.trim() }))} />
        )}
      </Field>
      <Field id="split-date" label={t("bill.date")}>
        {(aria) => (
          <CommitInput {...aria} type="date" className="field-control" value={bill.bill_date}
            onCommit={(date) => date && onChange((current) => ({ ...current, bill_date: date }))} />
        )}
      </Field>
    </div>
  );
}

function SaveNote({ state, settled, onRetry, onReload }: { state: SaveState; settled: boolean; onRetry: () => void; onReload: () => void }) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  if (state === "failed" || state === "outdated") {
    const failed = state === "failed";
    return (
      <div className="sb-save is-problem" role="alert">
        <span>{t(failed ? "bill.saveFailed" : "bill.outdated")}</span>
        <button type="button" className="ws-btn" onClick={failed ? onRetry : onReload}>{failed ? tc("tryAgain") : t("bill.reload")}</button>
      </div>
    );
  }
  return <span className="sb-save t-meta">{t(settled ? "bill.saved" : "bill.saving")}</span>;
}

/** On a phone the shares stay in view while items are assigned far above them. */
function TotalsBar({ bill }: { bill: SplitBill }) {
  const t = useTranslations("splitBill");
  const format = useFormat();
  return (
    <div className="sb-bar">
      <p tabIndex={0} role="group" aria-label={t("bar.label")}>
        {bill.members.map((member) => (
          <span key={member.person_id}>
            {member.is_self ? t("me") : member.name} <strong>{member.share === null ? "" : format.integer(member.share)}</strong>
          </span>
        ))}
      </p>
      <a className="ws-btn ws-btn-ink" href="#split-send">{t("bar.send")}</a>
    </div>
  );
}
