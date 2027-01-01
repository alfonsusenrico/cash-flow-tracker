"use client";

import { Suspense, useState } from "react";
import dynamic from "next/dynamic";
import { useSearchParams } from "next/navigation";
import { useTranslations } from "next-intl";
import { useAppCtx } from "@/components/layout/AppLayout";
import { useAnalysisPeriods, useSharedPeriod } from "@/components/analysis/period";
import { RingkasanTab } from "@/components/analysis/RingkasanTab";
import type { AnalysisTab, FlowView } from "@/components/analysis/types";
import { DATE_PATTERN, analysisHref, parseTab } from "@/components/analysis/url";
import { PeriodStepper } from "@/components/ui/PeriodStepper";
import { PageActions } from "@/components/workspace/context";
import { Segmented } from "@/components/workspace/primitives";
import { cycleLabelEnd } from "@/lib/monthlyReport";
import { replaceSearch } from "@/lib/urlState";

// The calendar and the map load with their tab, so Ringkasan's first load does not carry them.
const loading = () => <div className="skel an-skel-tab" role="status" aria-busy="true" />;
const KalenderTab = dynamic(() => import("@/components/analysis/calendar/KalenderTab").then((module) => module.KalenderTab), { ssr: false, loading });
const PetaAliranTab = dynamic(() => import("@/components/analysis/flow/PetaAliranTab").then((module) => module.PetaAliranTab), { ssr: false, loading });

export default function AnalyticsPage() {
  return (
    <Suspense fallback={null}>
      <Analysis />
    </Suspense>
  );
}

/**
 * Analisis (apply-markas-analisis): the basis segment and the period stepper in the title block and the selected
 * view. The tabs are in the layout Laporan shares. The period applies to all three views; every figure is the server's.
 */
function Analysis() {
  const t = useTranslations();
  const search = useSearchParams();
  const { setTimeframe, setCycleOffset } = useAppCtx();
  const tab = parseTab(search.get("tab"));
  const dayParam = search.get("day");
  const day = dayParam && DATE_PATTERN.test(dayParam) ? dayParam : null;
  const viewParam = search.get("view");
  const view: FlowView | null = viewParam === "tabel" ? "tabel" : viewParam === "peta" ? "peta" : null;
  const { basis, offset, rolling } = useSharedPeriod();
  const { viewed } = useAnalysisPeriods(basis, offset);
  // Before the first confirmed salary no cycle is listed; the tab's own window label stands in.
  const [windowLabel, setWindowLabel] = useState<string | null>(null);

  const go = (next: AnalysisTab, extra: { day?: string | null; view?: FlowView | null } = {}) =>
    replaceSearch(analysisHref(next, extra, new URLSearchParams(search.toString())));

  return (
    <>
      <PageActions>
        <Segmented
          label={t("analysis.page.basis")}
          options={[{ value: "cycle", label: t("terms.payCycle") }, { value: "month", label: t("terms.calendarMonth") }]}
          value={basis}
          onChange={(value) => setTimeframe(value)}
        />
        <PeriodStepper
          unit={basis === "month" ? "Bulan" : "Siklus"}
          label={viewed?.label ?? windowLabel}
          period={viewed ? { start: viewed.start_date, end: cycleLabelEnd(viewed) } : null}
          offset={offset}
          onChange={setCycleOffset}
        />
      </PageActions>
      {rolling && <p className="t-meta an-rolling">{t("analysis.page.rollingNote")}</p>}
      {tab === "ringkasan" && (
        <RingkasanTab basis={basis} offset={offset} onWindowLabel={setWindowLabel} onOpenDay={(next) => go("kalender", { day: next })} />
      )}
      {tab === "kalender" && (
        <KalenderTab basis={basis} offset={offset} day={day} onSelectDay={(next) => go("kalender", { day: next })} onWindowLabel={setWindowLabel} />
      )}
      {tab === "aliran" && (
        <PetaAliranTab basis={basis} offset={offset} view={view} onView={(next) => go("aliran", { view: next })} onWindowLabel={setWindowLabel} />
      )}
    </>
  );
}
