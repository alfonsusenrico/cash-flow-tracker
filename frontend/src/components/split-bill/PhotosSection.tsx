"use client";

import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { useToast } from "@/components/workspace/overlays";
import { queryKeys } from "@/lib/queryKeys";
import { deletePhoto, PHOTO_LIMIT, photoUrl, readPhotos, uploadPhoto, type SplitBill } from "@/lib/splitBills";
import { PhotoButton } from "./PhotoButton";
import type { BillEditorState } from "./useBillEditor";

type Work = { step: "upload"; number: number; count: number } | { step: "read" } | { step: "done" } | { step: "failed"; message: string } | null;

/**
 * The bill's photos. Choosing them uploads and reads them at once; only when items would be replaced does the page
 * ask first. A failure keeps the photos and says what to do.
 */
export function PhotosSection({ bill, run, takePhotos, onReading }: {
  bill: SplitBill;
  run: BillEditorState["run"];
  takePhotos: (id: string) => File[];
  onReading: (reading: boolean) => void;
}) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  const client = useQueryClient();
  const { showToast } = useToast();
  const [work, setWork] = useState<Work>(null);
  const [asking, setAsking] = useState(false);
  const [viewed, setViewed] = useState<number | null>(null);
  const busy = work?.step === "upload" || work?.step === "read";
  const hasItems = bill.lines.length > 0;
  const refresh = () => client.invalidateQueries({ queryKey: queryKeys.splitBills.detail(bill.id) });

  const read = async (replace: boolean) => {
    setAsking(false);
    setWork({ step: "read" });
    onReading(true);
    try {
      await run(() => readPhotos(bill.id, replace));
      setWork({ step: "done" });
    } catch (error) {
      setWork({ step: "failed", message: (error as Error).message });
    } finally {
      onReading(false);
    }
  };
  const add = async (photos: File[]) => {
    const room = PHOTO_LIMIT - bill.photos.length;
    if (photos.length > room) showToast(t("photos.tooMany", { limit: String(PHOTO_LIMIT) }));
    const chosen = photos.slice(0, room);
    if (!chosen.length) return;
    try {
      for (const [index, photo] of chosen.entries()) {
        setWork({ step: "upload", number: index + 1, count: chosen.length });
        await uploadPhoto(bill.id, photo);
      }
    } catch (error) {
      setWork({ step: "failed", message: (error as Error).message });
      return;
    } finally {
      await refresh();
    }
    if (hasItems) {
      setWork(null);
      setAsking(true);
    } else {
      await read(false);
    }
  };
  const started = useRef(false);
  useEffect(() => {
    if (started.current) return;
    started.current = true;
    const photos = takePhotos(bill.id);
    if (photos.length) void add(photos);
    // Only the photos chosen before this bill opened; later ones come through the button.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const remove = useMutation({
    mutationFn: (photo: string) => deletePhoto(bill.id, photo),
    onSuccess: () => {
      setViewed(null);
      void refresh();
    },
    onError: (error: Error) => showToast(error.message),
  });
  const shown = viewed === null ? undefined : bill.photos[viewed];

  return (
    <section aria-label={t("photos.label")}>
      <div className="sb-photos">
        {bill.photos.map((photo, index) => (
          <button key={photo.id} type="button" className="sb-photo" aria-haspopup="dialog" aria-label={t("photos.open", { number: String(index + 1) })} onClick={() => setViewed(index)}>
            {/* A private file behind the session: the image optimizer cannot fetch it. */}
            {/* eslint-disable-next-line @next/next/no-img-element */}
            <img src={photoUrl(bill.id, photo.id)} alt="" />
          </button>
        ))}
        {bill.photos.length < PHOTO_LIMIT && (
          <PhotoButton label={bill.photos.length ? t("photos.add") : t("page.photo")} disabled={busy} onPhotos={(photos) => void add(photos)} />
        )}
        {bill.photos.length > 0 && !busy && !asking && (
          <button type="button" className="ws-btn ws-btn-quiet" onClick={() => (hasItems ? setAsking(true) : void read(false))}>
            {t("photos.readAgain")}
          </button>
        )}
      </div>
      <p className="t-meta sb-work" role="status">
        {work?.step === "upload" && t("photos.uploading", { number: String(work.number), total: String(work.count) })}
        {work?.step === "read" && t("photos.reading")}
        {work?.step === "done" && t("photos.read")}
      </p>
      {work?.step === "failed" && <p className="err sb-work" role="alert">{work.message}</p>}
      {asking && (
        <div className="box" role="alert">
          <div className="grow">
            <p className="t-body">{t("photos.replaceAsk")}</p>
            <div className="sb-actions">
              <button type="button" className="ws-btn" onClick={() => void read(true)}>{t("photos.replaceYes")}</button>
              <button type="button" className="ws-btn ws-btn-quiet" onClick={() => setAsking(false)}>{t("photos.replaceNo")}</button>
            </div>
          </div>
        </div>
      )}
      {shown && viewed !== null && (
        <ShellDialog open onClose={() => setViewed(null)} title={t("photos.title", { number: String(viewed + 1) })} width={720} closeLabel={tc("close")} scrollFocusable
          footer={<button type="button" className="ws-btn ws-btn-quiet c-expense" disabled={remove.isPending} onClick={() => remove.mutate(shown.id)}>{t("photos.remove")}</button>}>
          {/* eslint-disable-next-line @next/next/no-img-element */}
          <img className="sb-photo-full" src={photoUrl(bill.id, shown.id)} alt={t("photos.title", { number: String(viewed + 1) })} />
        </ShellDialog>
      )}
    </section>
  );
}
