"use client";

import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { ListRow } from "@/components/workspace/lists";
import { ErrorState, Skeleton } from "@/components/workspace/primitives";
import { ShellDialog } from "@/components/workspace/ShellDialog";
import { queryKeys } from "@/lib/queryKeys";
import { getPeople, type SplitPerson } from "@/lib/splitBills";
import { PersonDialog } from "./PersonDialog";

export function PeopleDialog({ onClose }: { onClose: () => void }) {
  const t = useTranslations("splitBill");
  const tc = useTranslations("common");
  const query = useQuery({ queryKey: queryKeys.splitBills.people, queryFn: getPeople });
  const [editing, setEditing] = useState<SplitPerson | "new" | null>(null);
  if (editing) return <PersonDialog person={editing === "new" ? null : editing} onClose={() => setEditing(null)} />;
  const people = query.data?.people;
  return (
    <ShellDialog open onClose={onClose} title={t("person.manage")} width={480} closeLabel={tc("close")}
      footer={<button type="button" className="ws-btn" onClick={() => setEditing("new")}><Icon name="plus" className="h-4 w-4" />{t("person.new")}</button>}>
      {query.isError && !people ? <ErrorState message={t("page.failed")} onRetry={() => void query.refetch()} /> : !people ? <Skeleton className="h-16 w-full" /> : (
        <>
          <ul className="list">
            {people.map((person) => (
              <li key={person.id}>
                <ListRow
                  layout="stacked"
                  onClick={() => setEditing(person)}
                  title={person.is_self ? `${person.name} · ${t("me")}` : person.name}
                  meta={[person.phone && `+${person.phone}`, ...person.payments.map((payment) => payment.provider)].filter(Boolean).join(" · ") || undefined}
                  chevron
                />
              </li>
            ))}
          </ul>
          {people.length === 1 && <p className="t-meta">{t("person.empty")}</p>}
        </>
      )}
    </ShellDialog>
  );
}
