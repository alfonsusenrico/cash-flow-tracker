"use client";

import { Suspense, useContext, type ReactNode } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { AnalysisTabs } from "@/components/analysis/AnalysisTabs";
import { useAnalysisPeriods, useSharedPeriod } from "@/components/analysis/period";
import type { AnalysisSection } from "@/components/analysis/types";
import { analysisHref, parseTab, reportHref } from "@/components/analysis/url";
import { WorkspaceContext } from "@/components/workspace/context";
import { REPORT_HREF } from "@/components/workspace/navigation";
import { replaceSearch } from "@/lib/urlState";

export default function AnalysisLayout({ children }: { children: ReactNode }) {
  return (
    <Suspense fallback={null}>
      <AnalysisFrame>{children}</AnalysisFrame>
    </Suspense>
  );
}

/**
 * Analisis's frame (simplify-menus D1): one tab list over `/insights` and `/laporan`. Both pages share this layout, so
 * the tabs keep focus while the page below them changes.
 */
function AnalysisFrame({ children }: { children: ReactNode }) {
  const pathname = usePathname();
  const search = useSearchParams();
  const router = useRouter();
  const newReport = useContext(WorkspaceContext)?.reportBadge ?? false;
  const { basis, offset } = useSharedPeriod();
  const { viewed } = useAnalysisPeriods(basis, offset);
  const onReport = pathname === REPORT_HREF;
  const selected: AnalysisSection = onReport ? "laporan" : parseTab(search.get("tab"));

  const select = (next: AnalysisSection) => {
    if (next === selected) return;
    if (next === "laporan") router.push(reportHref(basis, viewed));
    else if (onReport) router.push(analysisHref(next));
    else replaceSearch(analysisHref(next, {}, new URLSearchParams(search.toString())));
  };

  return (
    <div className="an-page">
      <AnalysisTabs value={selected} onSelect={select} newReport={newReport && !onReport} />
      <div id="analysis-panel" role="tabpanel" aria-labelledby={`analysis-tab-${selected}`}>
        {children}
      </div>
    </div>
  );
}
