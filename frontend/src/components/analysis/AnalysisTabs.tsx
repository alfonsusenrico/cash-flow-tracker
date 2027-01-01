"use client";

import { useRef, type KeyboardEvent } from "react";
import { useTranslations } from "next-intl";
import type { AnalysisSection } from "./types";
import { ANALYSIS_SECTIONS } from "./url";

const TAB_KEYS = { ringkasan: "overview", kalender: "calendar", aliran: "flow", laporan: "report" } as const satisfies Record<AnalysisSection, string>;

/**
 * Underline tabs (apply-markas-analisis D3): an ARIA tab list with roving focus, ←/→, Home and End. The caller changes
 * the address. `newReport` marks Laporan while a fresh report waits.
 */
export function AnalysisTabs({ value, onSelect, newReport = false }: { value: AnalysisSection; onSelect: (tab: AnalysisSection) => void; newReport?: boolean }) {
  const nav = useTranslations("nav");
  const t = useTranslations("analysis.tabs");
  const refs = useRef<(HTMLButtonElement | null)[]>([]);
  const onKey = (event: KeyboardEvent<HTMLDivElement>) => {
    const index = ANALYSIS_SECTIONS.indexOf(value);
    let next = index;
    if (event.key === "ArrowRight") next = (index + 1) % ANALYSIS_SECTIONS.length;
    else if (event.key === "ArrowLeft") next = (index - 1 + ANALYSIS_SECTIONS.length) % ANALYSIS_SECTIONS.length;
    else if (event.key === "Home") next = 0;
    else if (event.key === "End") next = ANALYSIS_SECTIONS.length - 1;
    else return;
    event.preventDefault();
    onSelect(ANALYSIS_SECTIONS[next]);
    refs.current[next]?.focus();
  };
  return (
    <div className="tabs an-tabs">
      <div role="tablist" aria-label={t("label")} className="tab-list" onKeyDown={onKey}>
        {ANALYSIS_SECTIONS.map((tab, index) => (
          <button
            key={tab}
            ref={(element) => {
              refs.current[index] = element;
            }}
            type="button"
            role="tab"
            className="tab"
            id={`analysis-tab-${tab}`}
            aria-selected={tab === value}
            aria-controls="analysis-panel"
            aria-label={tab === "laporan" && newReport ? nav("linkWithBadge", { label: t(TAB_KEYS[tab]), badge: nav("reportReady") }) : undefined}
            tabIndex={tab === value ? 0 : -1}
            onClick={() => onSelect(tab)}
          >
            {t(TAB_KEYS[tab])}
            {tab === "laporan" && newReport && <span className="t-meta" aria-hidden="true">1</span>}
          </button>
        ))}
      </div>
    </div>
  );
}
