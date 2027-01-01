import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { WorkspaceContext, type WorkspaceValue } from "@/components/workspace/context";
import { api } from "@/lib/api";
import { renderWithIntl } from "@/lib/i18n/testing";
import AnalysisLayout from "./layout";

const navigation = vi.hoisted(() => ({ pathname: "/insights", params: new URLSearchParams(), push: vi.fn() }));
vi.mock("next/navigation", () => ({
  usePathname: () => navigation.pathname,
  useSearchParams: () => navigation.params,
  useRouter: () => ({ push: navigation.push }),
}));
const urlState = vi.hoisted(() => ({ replaceSearch: vi.fn() }));
vi.mock("@/lib/urlState", () => urlState);
vi.mock("@/lib/api", () => ({ api: { get: vi.fn() } }));
const app = vi.hoisted(() => ({ timeframe: "month", cycleOffset: 0 }));
vi.mock("@/components/layout/AppLayout", () => ({ useAppCtx: () => app }));

const PERIODS = [
  { start_date: "2026-11-01", label: "November 2026", complete: false },
  { start_date: "2026-10-01", label: "Oktober 2026", complete: true },
];

function renderLayout({ reportBadge = false } = {}) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return renderWithIntl(
    <QueryClientProvider client={queryClient}>
      <WorkspaceContext.Provider value={{ reportBadge } as WorkspaceValue}>
        <AnalysisLayout><p>Isi halaman</p></AnalysisLayout>
      </WorkspaceContext.Provider>
    </QueryClientProvider>,
    { language: "id" },
  );
}

const tab = (name: string) => screen.getByRole("tab", { name });

describe("Analisis frame (simplify-menus)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    Object.assign(navigation, { pathname: "/insights", params: new URLSearchParams() });
    Object.assign(app, { timeframe: "month", cycleOffset: 0 });
    vi.mocked(api.get).mockResolvedValue({ periods: PERIODS });
  });

  it("selects Laporan at its own address and labels the page's panel with it", () => {
    navigation.pathname = "/laporan";
    renderLayout();
    expect(tab("Laporan")).toHaveAttribute("aria-selected", "true");
    expect(screen.getByRole("tabpanel", { name: "Laporan" })).toHaveTextContent("Isi halaman");
  });

  it("opens the finished period's own report, and the latest finished one while the period runs", async () => {
    const user = userEvent.setup();
    app.cycleOffset = -1;
    const past = renderLayout();
    await vi.waitFor(async () => {
      await user.click(tab("Laporan"));
      expect(navigation.push).toHaveBeenLastCalledWith("/laporan?basis=month&start=2026-10-01");
    });
    past.unmount();
    app.cycleOffset = 0;
    renderLayout();
    await vi.waitFor(async () => {
      await user.click(tab("Laporan"));
      expect(navigation.push).toHaveBeenLastCalledWith("/laporan?basis=month");
    });
  });

  it("returns from the report to a view without the report's own parameters", async () => {
    navigation.pathname = "/laporan";
    navigation.params = new URLSearchParams("basis=month&start=2026-09-01");
    renderLayout();
    await userEvent.setup().click(tab("Kalender"));
    expect(navigation.push).toHaveBeenCalledWith("/insights?tab=kalender");
    expect(urlState.replaceSearch).not.toHaveBeenCalled();
  });

  it("marks a new report on its tab until the report is open", () => {
    const view = renderLayout({ reportBadge: true });
    expect(within(tab("Laporan, laporan baru siap")).getByText("1")).toHaveAttribute("aria-hidden", "true");
    view.unmount();
    navigation.pathname = "/laporan";
    renderLayout({ reportBadge: true });
    expect(tab("Laporan")).toBeInTheDocument();
  });
});
