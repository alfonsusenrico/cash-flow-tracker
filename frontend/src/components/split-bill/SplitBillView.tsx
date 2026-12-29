"use client";

import { useCallback, useRef, useState } from "react";
import { usePathname, useSearchParams } from "next/navigation";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { PageActions } from "@/components/workspace/context";
import { useToast } from "@/components/workspace/overlays";
import { queryKeys } from "@/lib/queryKeys";
import { createBill } from "@/lib/splitBills";
import { pushSearch } from "@/lib/urlState";
import { BillList } from "./BillList";
import { BillPage } from "./BillPage";
import { PeopleDialog } from "./PeopleDialog";
import { PhotoButton } from "./PhotoButton";

const PARAM = "bill";

/**
 * Split bill (split-bill D9): the list, or one bill kept in the address as `?bill=`. Choosing photos here creates the
 * bill, opens it, and hands it the photos, so photographing is the only step before the result.
 */
export function SplitBillView() {
  const t = useTranslations("splitBill");
  const pathname = usePathname();
  const id = useSearchParams().get(PARAM);
  const client = useQueryClient();
  const { showToast } = useToast();
  const [managing, setManaging] = useState(false);
  const chosen = useRef<{ id: string; photos: File[] } | null>(null);

  const open = useCallback((bill: string | null) => {
    pushSearch(bill ? `${pathname}?${PARAM}=${bill}` : pathname);
  }, [pathname]);
  const create = useMutation({
    mutationFn: createBill,
    onSuccess: (bill, photos: File[]) => {
      client.setQueryData(queryKeys.splitBills.detail(bill.id), bill);
      void client.invalidateQueries({ queryKey: queryKeys.splitBills.list });
      chosen.current = { id: bill.id, photos };
      open(bill.id);
    },
    onError: () => showToast(t("page.createFailed")),
  });
  /** The photos chosen on the list, once. */
  const takePhotos = useCallback((bill: string) => {
    const photos = chosen.current?.id === bill ? chosen.current.photos : [];
    chosen.current = null;
    return photos;
  }, []);

  if (id) return <BillPage key={id} id={id} takePhotos={takePhotos} onBack={() => open(null)} />;
  const actions = (
    <>
      <button type="button" className="ws-btn" disabled={create.isPending} onClick={() => create.mutate([])}>
        <Icon name="edit" className="h-4 w-4" />
        {t("page.type")}
      </button>
      <PhotoButton primary label={t("page.photo")} disabled={create.isPending} onPhotos={(photos) => create.mutate(photos)} />
    </>
  );
  return (
    <div className="stack">
      <PageActions more={[{ key: "people", label: t("page.people"), icon: "user", onSelect: () => setManaging(true) }]}>
        {actions}
      </PageActions>
      <BillList onOpen={open} />
      {managing && <PeopleDialog onClose={() => setManaging(false)} />}
    </div>
  );
}
