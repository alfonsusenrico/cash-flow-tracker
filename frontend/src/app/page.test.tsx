import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { axe } from "vitest-axe";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "@/lib/api";
import { headerFor } from "@/components/beranda/BerandaView";
import { RegionProvider } from "@/lib/format";
import { renderWithIntl, testWords } from "@/lib/i18n/testing";
import type { CycleSummary } from "@/components/beranda/types";
import { WorkspaceContext, type WorkspaceValue } from "@/components/workspace/context";
import { ShortcutProvider } from "@/components/workspace/shortcuts";
import BerandaPage from "./page";

vi.mock("@/lib/api", () => ({
  api: { get: vi.fn(), post: vi.fn(), patch: vi.fn(), del: vi.fn() },
  getDevices: vi.fn().mockResolvedValue({ ok: true, devices: [] }),
  ApiError: class ApiError extends Error {
    constructor(readonly status: number, readonly detail: unknown) {
      super(typeof detail === "string" ? detail : "Request failed");
    }
  },
}));
vi.mock("next/navigation", () => ({ usePathname: () => "/", useRouter: () => ({ push: vi.fn() }) }));
vi.mock("@/components/recurring/PendingScheduledBanner", () => ({ PendingScheduledBanner: () => null }));
vi.mock("@/components/recurring/PlansDialog", () => ({ PlansDialog: () => null }));
// "Sembunyikan saldo" for the hidden-balance cases; the real context otherwise.
const display = vi.hoisted(() => ({ hidden: false }));
vi.mock("@/components/layout/AppLayout", async (importOriginal) => {
  const actual = await importOriginal<typeof import("@/components/layout/AppLayout")>();
  return {
    ...actual,
    useAppCtx: () => {
      const context = actual.useAppCtx();
      return display.hidden ? { ...context, hideBalances: true, bal: () => "Rp ••••••" } : context;
    },
  };
});

const NOW = new Date("2026-11-02T09:20:00Z"); // 16.20 in Jakarta, day 9 of a cycle that started 25 October

/**
 * The server's label sources (add-language-system D7): Kakeibo buckets are fixed wording with their note as codes,
 * income categories and waiting rows are the user's own names.
 */
function withSources(summary: CycleSummary): CycleSummary {
  const bucket = (line: CycleSummary["keluar"]["lines"][number]) => ({
    ...line,
    label_source: "system" as const,
    note_codes: line.key === "saving" ? [{ code: "includes_savings_moves" as const, params: {} }] : [],
  });
  return {
    ...summary,
    keluar: { ...summary.keluar, lines: summary.keluar.lines.map(bucket) },
    spending: { ...summary.spending, lines: summary.spending.lines.map(bucket) },
    fresh_saving: { ...summary.fresh_saving, lines: summary.fresh_saving.lines.map(bucket) },
    masuk: { ...summary.masuk, lines: summary.masuk.lines.map((line) => ({ ...line, label_source: "user" as const })) },
    waiting: { ...summary.waiting, lines: summary.waiting.lines.map((line) => ({ ...line, label_source: "user" as const, label_key: null })) },
  };
}

/** The approved preview's numbers (2 November, day 9 of the cycle since 25 October). */
function previewSummary(): CycleSummary {
  return withSources({
    ok: true,
    as_of: "2026-11-02T16:20:00+07:00",
    period: { basis: "cycle", status: "open", cycle_status: "open", start_date: "2026-10-25", today: "2026-11-02", day_index: 9,
      label: "Siklus sejak 25 Okt", cycle_offset_basis: "cycle" },
    expected_salary: { status: "estimated", date: "2026-11-25", basis: "regular_receipts",
      receipt_dates: ["2026-08-25", "2026-09-25", "2026-10-25"], reason: null },
    keluar: {
      total: 3_164_500,
      offsets_total: 0,
      lines: [
        { key: "need", label: "Kebutuhan", amount: 1_420_000, note: null, href: "/ledger?period=cycle&kakeibo=need" },
        { key: "want", label: "Keinginan", amount: 610_000, note: null, href: "/ledger?period=cycle&kakeibo=want" },
        { key: "culture", label: "Budaya", amount: 245_000, note: null, href: "/ledger?period=cycle&kakeibo=culture" },
        { key: "unexpected", label: "Tak Terduga", amount: 89_500, note: null, href: "/ledger?period=cycle&kakeibo=unexpected" },
        { key: "saving", label: "Tabungan", amount: 800_000, note: "Termasuk uang yang dipindah ke kantong tabungan atau diinvestasikan",
          href: "/ledger?period=cycle&kakeibo=saving" },
        { key: "unclassified", label: "Belum diklasifikasi", amount: 0, note: null, href: "/ledger?period=cycle&kakeibo=unclassified" },
      ],
    },
    spending: { amount: 2_364_500, lines: [
      { key: "need", label: "Kebutuhan", amount: 1_420_000, note: null, href: "/ledger?period=cycle&kakeibo=need" },
      { key: "want", label: "Keinginan", amount: 610_000, note: null, href: "/ledger?period=cycle&kakeibo=want" },
      { key: "culture", label: "Budaya", amount: 245_000, note: null, href: "/ledger?period=cycle&kakeibo=culture" },
      { key: "unexpected", label: "Tak Terduga", amount: 89_500, note: null, href: "/ledger?period=cycle&kakeibo=unexpected" },
      { key: "unclassified", label: "Belum diklasifikasi", amount: 0, note: null, href: "/ledger?period=cycle&kakeibo=unclassified" },
    ] },
    fresh_saving: { amount: 800_000, lines: [
      { key: "saving", label: "Tabungan", amount: 800_000, note: "Termasuk uang yang dipindah ke kantong tabungan atau diinvestasikan",
        href: "/ledger?period=cycle&kakeibo=saving" },
    ] },
    masuk: { total: 9_800_000, lines: [
      { key: "gaji", label: "Gaji", amount: 9_500_000, href: "/ledger?period=cycle&type=income&category=gaji" },
      { key: "refund", label: "Refund", amount: 300_000, href: "/ledger?period=cycle&type=income&category=refund" },
    ] },
    waiting: { count: 4, total: 581_000, in_keluar: 357_000, not_in_keluar: 224_000, lines: [
      { section: "questions", transaction_id: "qris", label: "QRIS 0812-xxxx", account_name: "Dompet Digital", type: "expense",
        date: "2026-11-02T09:05:00Z", amount: 45_000, in_keluar: true, in_keluar_as: "unclassified" },
      { section: "awaiting", transaction_id: "rdn-1", label: "RDN Contoh keluar", account_name: "RDN Contoh", type: "expense",
        date: "2026-10-29T03:30:00Z", amount: 112_000, in_keluar: false, in_keluar_as: null },
      { section: "awaiting", transaction_id: "rdn-2", label: "RDN Contoh keluar", account_name: "RDN Contoh", type: "expense",
        date: "2026-11-01T03:30:00Z", amount: 112_000, in_keluar: false, in_keluar_as: null },
      { section: "groups", transaction_id: "toko", label: "Toko Serba Ada", account_name: "Bank Utama", type: "expense",
        date: "2026-11-01T12:20:00Z", amount: 312_000, in_keluar: true, in_keluar_as: "unclassified" },
    ] },
    scheduled: { total: 1_713_500, window_start: "2026-10-25", window_end: "2026-11-24", window_basis: "expected_salary", lines: [
      { kind: "plan", rule_id: "streamio", label: "Streamio", due_date: "2026-11-03", overdue: false, amount: 65_000 },
      { kind: "plan", rule_id: "laptop", label: "Cicilan Laptop", due_date: "2026-11-05", overdue: false, amount: 600_000 },
      { kind: "plan", rule_id: "internet", label: "Internet Rumah", due_date: "2026-11-10", overdue: false, amount: 330_000 },
      { kind: "goal", goal_id: "lombok", label: "Liburan Lombok", target_date: "2027-06-30", months_left: 8, set_aside: 600_000, funded: 0, amount: 600_000 },
      { kind: "goal", goal_id: "dd", label: "Dana Darurat", target_date: "2027-12-31", months_left: 14, set_aside: 118_500, funded: 0, amount: 118_500 },
    ] },
    // Uang harian 8.035.500 − Tagihan kredit 1.400.000 − Terjadwal 1.713.500 = 4.922.000 (count-safe-amount-from-daily-money).
    safe_amount: {
      amount: 4_922_000, short_by: 0,
      daily_money: { total: 8_035_500, accounts: [
        { account_id: "bu", name: "Utama", parent_name: "Bank Utama", amount: 6_500_000 },
        { account_id: "dw", name: "Dompet Digital", parent_name: null, amount: 1_200_000 },
        { account_id: "cash", name: "Tunai", parent_name: null, amount: 335_500 },
      ] },
      credit_owed: { total: 1_400_000, accounts: [
        { account_id: "spay", name: "SPayLater", amount: 1_400_000, next_due: { due_date: "2026-11-11", left_to_pay: 434_000 } },
      ] },
      scheduled: { total: 1_713_500, window_end: "2026-11-24", window_basis: "expected_salary", lines: [
        { kind: "plan", rule_id: "streamio", label: "Streamio", due_date: "2026-11-03", overdue: false, amount: 65_000, safe_amount: 65_000, not_counted_reason: null },
        { kind: "plan", rule_id: "laptop", label: "Cicilan Laptop", due_date: "2026-11-05", overdue: false, amount: 600_000, safe_amount: 600_000, not_counted_reason: null },
        { kind: "plan", rule_id: "internet", label: "Internet Rumah", due_date: "2026-11-10", overdue: false, amount: 330_000, safe_amount: 330_000, not_counted_reason: null },
        { kind: "goal", goal_id: "lombok", label: "Liburan Lombok", target_date: "2027-06-30", months_left: 8, set_aside: 600_000, funded: 0, amount: 600_000,
          safe_amount: 600_000, not_counted_reason: null },
        { kind: "goal", goal_id: "dd", label: "Dana Darurat", target_date: "2027-12-31", months_left: 14, set_aside: 118_500, funded: 0, amount: 118_500,
          safe_amount: 118_500, not_counted_reason: null },
      ] },
    },
    safe_to_spend: { status: "available", reason: null, detail: null, per_day: 214_000, days_left: 23, rounding: 1000, over_by: null },
    net_worth: { total: 46_330_000, liquid: 21_480_000, investment: 27_250_000, debts: 2_400_000, lines: [
      { key: "liquid", label: "Dana likuid", amount: 21_480_000 },
      { key: "investment", label: "Investasi", amount: 27_250_000 },
      { key: "debt:laptop", label: "Cicilan Laptop", amount: -2_400_000 },
    ] },
    comparison: { status: "available", compared_days: 9, label: "Siklus sejak 25 Okt", previous_label: "Siklus 25 Sep – 24 Okt",
      keluar: { current: 3_164_500, previous: 3_010_000, change: 154_500 },
      masuk: { current: 9_800_000, previous: 9_500_000, change: 300_000 },
      belanja: { current: 2_364_500, previous: 2_410_000, change: -45_500 } },
  });
}

const queue = {
  ok: true, truncated: false,
  counts: { attention: 4, unreviewed: 3, questions: 1, needs_review: 1, auto: 0, groups: 1, awaiting: 2, ambiguous: 0 },
  questions: [{ event_id: "e1", post_time: "2026-11-02T09:05:00Z",
    question: { question_id: "q1", prompt: "Apa ini?", suggestions: [] },
    transaction: { id: "qris", type: "expense", amount: 45_000, date: "2026-11-02T09:05:00Z", account_name: "Dompet Digital",
      name: "QRIS 0812-xxxx", merchant: null, category_name: null } }],
  groups: [{ key: "toko", kind: "merchant", type: "expense", label: "Toko Serba Ada", count: 1, total: 312_000, needs_review_count: 1, auto_count: 0,
    first_date: "2026-11-01T12:20:00Z", last_date: "2026-11-01T12:20:00Z", reasons: [], category: null,
    transactions: [{ id: "toko", date: "2026-11-01T12:20:00Z" }] }],
  awaiting: [
    { id: "rdn-1", account_name: "RDN Contoh", amount: 112_000, date: "2026-10-29T03:30:00Z" },
    { id: "rdn-2", account_name: "RDN Contoh", amount: 112_000, date: "2026-11-01T03:30:00Z" },
  ],
  ambiguous: [],
};

const plan = { id: "streamio", name: "Streamio", type: "expense", amount: 65_000, next_due_date: "2026-11-03", is_active: true,
  source_account_name: "Dompet Digital" };

const recent = [
  { id: "qris", type: "expense", amount: 45_000, name: null, merchant: "QRIS 0812-xxxx", account_id: "dw", account_name: "Dompet Digital",
    date: "2026-11-02T09:05:00Z", review_status: "needs_review", source: "notification", classified_by: "ai", category_name: null },
  { id: "topup-out", type: "expense", amount: 250_000, name: "", account_id: "rdn", account_name: "RDN Contoh", date: "2026-11-02T03:00:00Z",
    movement_id: "t1", movement_role: "outbound", investment_topup_id: "topup-1", transfer_target_account_name: "Reksa Dana A",
    category_name: "Internal Movement", category_system_key: "internal_movement", review_status: "reviewed" },
  { id: "topup-in", type: "income", amount: 250_000, name: "", account_id: "rda", account_name: "Reksa Dana A", date: "2026-11-02T03:00:00Z",
    movement_id: "t1", movement_role: "inbound", investment_topup_id: "topup-1", partner_id: "topup-out", category_name: "Internal Movement", category_system_key: "internal_movement",
    review_status: "reviewed" },
  { id: "move-out", type: "expense", amount: 500_000, name: "", account_id: "bu", account_name: "Bank Utama", date: "2026-11-02T02:12:00Z",
    movement_id: "m1", movement_role: "outbound", transfer_target_account_name: "Dompet Digital", category_name: "Internal Movement", category_system_key: "internal_movement",
    review_status: "auto" },
  { id: "move-in", type: "income", amount: 500_000, name: "", account_id: "dw", account_name: "Dompet Digital", date: "2026-11-02T02:12:00Z",
    movement_id: "m1", movement_role: "inbound", partner_id: "move-out", category_name: "Internal Movement", category_system_key: "internal_movement", review_status: "auto" },
  { id: "kopi", type: "expense", amount: 32_000, name: null, merchant: "Kopi Pagi", account_id: "dw", account_name: "Dompet Digital",
    date: "2026-11-02T00:45:00Z", kakeibo_type: "want", review_status: "auto", source: "notification", classified_by: "habit" },
];

let summary: CycleSummary | Error = previewSummary();
let reviewQueue: typeof queue = queue;
let plans: (typeof plan)[] = [plan];
let overview: unknown = { kpis: { runway_status: "unknown", coverage_months: null, runway_months: null, runway_days: null, emergency_fund_balance: 0,
  monthly_primary_expense: null, essential_cost: { method: "unknown" } } };
let activityRows: unknown[] = recent;
let accounts: unknown[] = [];
let creditOverviews: Record<string, unknown> = {};
let creditRows: Record<string, unknown[] | Error> = {};

function mockApi() {
  vi.mocked(api.get).mockImplementation(async (path: string) => {
    if (path === "/dashboard/cycle-summary") {
      if (summary instanceof Error) throw summary;
      return summary;
    }
    if (path.startsWith("/dashboard/overview")) {
      if (overview instanceof Error) throw overview;
      return overview;
    }
    if (path === "/review/queue") {
      if (reviewQueue instanceof Error) throw reviewQueue;
      return reviewQueue;
    }
    if (path === "/recurring") return { rules: plans };
    if (path === "/recurring/pending") return { rules: [], recent_auto_links: [] };
    const accountRows = /^\/transactions\?account_id=([^&]+)/.exec(path);
    if (accountRows) {
      const rows = creditRows[accountRows[1]];
      if (rows instanceof Error) throw rows;
      return { transactions: rows ?? [] };
    }
    if (path.startsWith("/transactions?")) return { transactions: activityRows };
    const overviewPath = /^\/credit\/accounts\/([^/?]+)$/.exec(path);
    if (overviewPath) return creditOverviews[overviewPath[1]];
    const detail = /^\/transactions\/([^/?]+)$/.exec(path);
    if (detail) return { transaction: { ...recent.find((row) => row.id === detail[1]), waiting: false, origin: null } };
    if (path === "/accounts") return { accounts };
    throw new Error(`Unexpected GET ${path}`);
  });
}

function renderBeranda(language: "en" | "id" = "id") {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  return renderWithIntl(
    <QueryClientProvider client={queryClient}>
      <ShortcutProvider>
        <BerandaPage />
      </ShortcutProvider>
    </QueryClientProvider>,
    { language },
  );
}

/** Beranda once its figures and lists are in. */
async function beranda() {
  const view = renderBeranda();
  const hero = await screen.findByRole("region", { name: "Aman dipakai" });
  await screen.findByRole("region", { name: "Aktivitas terbaru" });
  await screen.findByRole("region", { name: "Perlu tindakan" });
  return { ...view, hero };
}
const region = (name: string) => screen.getByRole("region", { name });
const panel = () => screen.getByRole("complementary", { name: "Ringkasan simpanan" });
const figureOf = (hero: HTMLElement, label: string) =>
  [...hero.querySelectorAll(".fig-block")].find((block) => block.querySelector(".fb-label")?.textContent === label) as HTMLElement;
const rowTexts = (scope: HTMLElement) => [...scope.querySelectorAll(".list > li > .row")].map((row) => row.textContent);

async function openRincian(hero: HTMLElement) {
  const user = userEvent.setup();
  await user.click(within(hero).getByRole("button", { name: "Rincian aman dipakai" }));
  return { user, dialog: await screen.findByRole("dialog", { name: "Aman dipakai" }) };
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(NOW);
  summary = previewSummary();
  accounts = [];
  creditOverviews = {};
  creditRows = {};
  reviewQueue = queue;
  plans = [plan];
  overview = { kpis: { runway_status: "unknown", coverage_months: null, runway_months: null, runway_days: null, emergency_fund_balance: 0,
    monthly_primary_expense: null, essential_cost: { method: "unknown" } } };
  activityRows = recent;
  display.hidden = false;
  vi.clearAllMocks();
  mockApi();
});
afterEach(() => vi.useRealTimers());

describe("Beranda period", () => {
  it("names the cycle's span to the day before the expected salary, and its day", () => {
    expect(headerFor(previewSummary(), NOW, testWords())).toEqual({ title: "Senin, 2 November", subtitle: "Siklus gaji 25 Okt – 24 Nov · hari ke-9" });
  });

  it("ends the cycle's span on the label's last day from the server, whatever the salary estimate (improve-ledger-readability D5)", () => {
    const base = previewSummary();
    const estimated = { ...base, period: { ...base.period, label_end_date: "2026-11-28" } };
    expect(headerFor(estimated, NOW, testWords()).subtitle).toBe("Siklus gaji 25 Okt – 28 Nov · hari ke-9");
    const unknown = { ...estimated, scheduled: { ...base.scheduled, window_basis: "next_30_days" as const, window_end: "2026-12-01" } };
    expect(headerFor(unknown, NOW, testWords()).subtitle).toBe("Siklus gaji 25 Okt – 28 Nov · hari ke-9");
    expect(headerFor(unknown, NOW, testWords("en")).subtitle).toBe("Pay cycle 25 Oct – 28 Nov · day 9");
  });

  it("names only the cycle's start on an older API when the expected salary date is unknown", () => {
    const base = previewSummary();
    const unknown = { ...base, scheduled: { ...base.scheduled, window_basis: "next_30_days" as const, window_end: "2026-12-01" } };
    expect(headerFor(unknown, NOW, testWords()).subtitle).toBe("Siklus gaji sejak 25 Okt · hari ke-9");
  });

  it("falls back to the calendar month without a cycle, links to the salary settings and adds no heading of its own", async () => {
    const base = previewSummary();
    const month: CycleSummary = { ...base, period: { ...base.period, basis: "month", cycle_status: "not_configured", start_date: "2026-11-01", day_index: 2,
      cycle_offset_basis: "month", label: "November 2026" },
      safe_to_spend: { ...base.safe_to_spend, status: "unavailable", reason: "no_cycle", per_day: null, days_left: null } };
    summary = month;
    expect(headerFor(month, NOW, testWords()).subtitle).toBe("November · siklus gaji belum tersedia");
    const { hero } = await beranda();
    expect(screen.getByRole("link", { name: "Atur gaji di Pengaturan" })).toHaveAttribute("href", "/settings/gaji");
    expect(figureOf(hero, "Pengeluaran")).toHaveTextContent("sejak 1 November");
    expect(figureOf(hero, "Masuk")).toHaveTextContent("sejak 1 November");
    expect(hero.querySelector(".hero-sub")).toHaveTextContent("Siklus gaji belum ada");
    // The shell's title block holds the page's one h1.
    expect(document.querySelectorAll("h1")).toHaveLength(0);
  });
});

describe("Beranda hero", () => {
  it("shows the safe amount once at 44 px with its line, the split bar and three supporting figures, each a server field", async () => {
    const { hero } = await beranda();
    expect(hero.querySelector(".t-hero")).toHaveTextContent("Rp 4.922.000");
    expect(hero.querySelector(".hero-sub")).toHaveTextContent(/^23 hari lagi sampai gajian 25 Nov$/);
    expect(document.body).not.toHaveTextContent(/per hari|Rp 214\.000/);
    expect(figureOf(hero, "Masuk")).toHaveTextContent("MasukRp 9.800.000Gaji 25 Okt");
    expect(figureOf(hero, "Pengeluaran")).toHaveTextContent("PengeluaranRp 2.364.500sejak gaji 25 Okt");
    expect(figureOf(hero, "Ditabung & investasi")).toHaveTextContent("Ditabung & investasiRp 800.000Tabungan bertambah");
    // Terjadwal is part of the split bar and the Rincian, not a supporting figure (open-beranda-figures, owner 2026-11-13).
    expect(figureOf(hero, "Terjadwal")).toBeUndefined();
    expect(figureOf(hero, "Masuk")).toHaveClass("is-phone-hide");
    // The bar splits daily money into what is committed and what is free (count-safe-amount-from-daily-money D6).
    expect(within(hero).getByRole("img")).toHaveAccessibleName(
      "Uang harian Rp 8.035.500: Tagihan kredit 17%, Terjadwal 21%, Aman dipakai 61%",
    );
    expect(hero.querySelector(".hero-top .t-label")).toHaveTextContent(/^Aman dipakai$/);
    expect(document.querySelectorAll(".t-hero")).toHaveLength(1);
  });

  it("has exactly one Rincian and no dotted figure", async () => {
    await beranda();
    const rincian = screen.getAllByRole("button").filter((button) => button.textContent === "Rincian");
    expect(rincian).toHaveLength(1);
    expect(rincian[0]).toHaveAccessibleName("Rincian aman dipakai");
    expect(rincian[0]).toHaveAttribute("aria-haspopup", "dialog");
    expect(document.querySelector(".ws-xn")).toBeNull();
    expect(screen.queryByRole("button", { name: /lihat rincian/ })).not.toBeInTheDocument();
  });

  const unavailable = (detail: "irregular_receipts" | "no_salary_source", reason: "no_expected_salary" = "no_expected_salary") => {
    const base = previewSummary();
    return { ...base,
      expected_salary: { ...base.expected_salary, status: "unknown" as const, date: null, basis: null, reason: detail },
      safe_to_spend: { ...base.safe_to_spend, status: "unavailable" as const, reason, detail, per_day: null, days_left: null } };
  };
  it.each([
    ["the next salary date is unknown", () => unavailable("irregular_receipts"), "Tanggal gaji berikutnya belum diketahui"],
    ["no salary source is set", () => unavailable("no_salary_source"), "Sumber gaji belum diatur"],
    ["the salary is late", () => {
      const base = previewSummary();
      return { ...base, expected_salary: { ...base.expected_salary, status: "overdue" as const, date: "2026-11-01" },
        safe_to_spend: { ...base.safe_to_spend, status: "unavailable" as const, reason: "salary_overdue" as const, per_day: null, days_left: null } };
    }, "Gaji baru belum tercatat"],
  ])("keeps the period amount and says why when %s", async (_case, make, line) => {
    summary = make();
    const { hero } = await beranda();
    expect(hero.querySelector(".t-hero")).toHaveTextContent("Rp 4.922.000");
    expect(hero.querySelector(".hero-sub")).toHaveTextContent(new RegExp(`^${line}$`));
    expect(hero.querySelector(".hero-sub")!.textContent).not.toMatch(/\d+ hari/);
  });

  it("shows Rp 0 and what is short, never a negative safe amount", async () => {
    const base = previewSummary();
    summary = { ...base, safe_amount: { ...base.safe_amount, amount: 0, short_by: 300_000 }, safe_to_spend: { ...base.safe_to_spend, per_day: 0, over_by: 300_000 } };
    const { hero } = await beranda();
    expect(hero.querySelector(".t-hero")).toHaveTextContent(/^Rp 0$/);
    expect(hero.querySelector(".hero-sub")).toHaveTextContent("Kurang Rp 300.000 untuk tagihan kredit dan rencana");
    expect(hero).not.toHaveTextContent("−Rp 300.000");
    const { dialog } = await openRincian(hero);
    expect(rowTexts(dialog).slice(3, 5)).toEqual(["KurangRp 300.000", "Aman dipakaiRp 0"]);
    expect(dialog.querySelector(".is-over")).toHaveClass("row");
    expect(dialog.querySelector(".is-total .t-fig")).toHaveTextContent(/^Rp 0$/);
    expect(dialog).not.toHaveTextContent(/Aman dipakai\s*−/);
    expect(dialog).toHaveTextContent("Uang harian kurang Rp 300.000 untuk tagihan kredit dan rencana.");
  });

  it("lists the Rincian as daily money less credit owed and Terjadwal, and its total", async () => {
    const { hero } = await beranda();
    const { dialog } = await openRincian(hero);
    expect(dialog).toHaveTextContent("Rincian hitungan");
    expect(dialog).toHaveTextContent("Uang di kantong Uang harian, dikurangi semua utang kredit dan rencana yang dibayar dari uang harian sebelum gajian.");
    expect(rowTexts(dialog)).toEqual([
      "Uang harianRp 8.035.500", "Tagihan kredit−Rp 1.400.000", "Terjadwal sampai 24 Nov−Rp 1.713.500", "Aman dipakaiRp 4.922.000",
    ]);
    expect(dialog).toHaveTextContent("Gaji berikutnya diperkirakan 25 November, dari gaji yang dikonfirmasi tanggal 25 Agu, 25 Sep, 25 Okt.");
    expect(dialog.querySelector(".is-over")).toBeNull();
    expect(within(dialog).getByRole("link", { name: "Lihat di Rekening & Kantong" })).toHaveAttribute("href", "/accounts");
  });

  it("opens each line's parts in place: pockets, credit accounts, and plans with where they are counted", async () => {
    const base = previewSummary();
    const lines = base.safe_amount.scheduled.lines;
    summary = { ...base, safe_amount: { ...base.safe_amount, scheduled: { ...base.safe_amount.scheduled, lines: [
      ...lines,
      { kind: "plan", rule_id: "spay", label: "Bayar SPayLater", due_date: "2026-11-11", overdue: false, amount: 0, plan_amount: 434_000,
        counted_elsewhere: 434_000, credit_account_id: "spay", safe_amount: 0, not_counted_reason: "in_credit_owed" },
      { kind: "plan", rule_id: "asuransi", label: "Asuransi", due_date: "2026-11-15", overdue: false, amount: 250_000, safe_amount: 0, not_counted_reason: "paid_from_savings" },
    ] } } };
    const { hero } = await beranda();
    const { user, dialog } = await openRincian(hero);
    const parts = async (name: RegExp) => {
      const line = within(dialog).getByRole("button", { name });
      await user.click(line);
      expect(line).toHaveAttribute("aria-expanded", "true");
      return [...document.getElementById(line.getAttribute("aria-controls")!)!.querySelectorAll(".part")].map((part) => part.textContent);
    };
    expect(await parts(/^Uang harian/)).toEqual(["Bank Utama · UtamaRp 6.500.000", "Dompet DigitalRp 1.200.000", "TunaiRp 335.500"]);
    expect(await parts(/^Tagihan kredit/)).toEqual(["SPayLaterjatuh tempo 11 Nov−Rp 1.400.000"]);
    expect(await parts(/^Terjadwal/)).toEqual([
      "Tagihan: Streamiojatuh tempo 3 Nov−Rp 65.000", "Tagihan: Cicilan Laptopjatuh tempo 5 Nov−Rp 600.000",
      "Tagihan: Internet Rumahjatuh tempo 10 Nov−Rp 330.000",
      "Setoran target: Liburan LombokRp 600.000 per bulan, sudah masuk Rp 0−Rp 600.000",
      "Setoran target: Dana DaruratRp 118.500 per bulan, sudah masuk Rp 0−Rp 118.500",
      "Tagihan: Bayar SPayLaterjatuh tempo 11 Nov · sudah di Tagihan kreditRp 0",
      "Tagihan: Asuransijatuh tempo 15 Nov · dibayar dari tabunganRp 0",
    ]);
    expect(dialog).toHaveTextContent("Sampai sehari sebelum perkiraan gaji berikutnya (24 Nov).");
  });

  it("names a savings decrease in words", async () => {
    const base = previewSummary();
    summary = {
      ...base,
      fresh_saving: { ...base.fresh_saving, amount: -500_000 },
      keluar: { ...base.keluar, total: base.spending.amount - 500_000 },
      tabungan: { total: -500_000, masuk: 300_000, diambil: 600_000, belanja: 200_000, pilar_tabungan: 0 },
    };
    const { hero } = await beranda();
    expect(figureOf(hero, "Ditabung & investasi")).toHaveTextContent("Ditabung & investasiRp 500.000Tabungan berkurang");
  });
});

describe("Perlu tindakan", () => {
  it("Paying from Perlu tindakan: an overdue credit bill ranks with overdue plans and opens Perpindahan prefilled, posting nothing", async () => {
    reviewQueue = { ...queue, questions: [], groups: [], awaiting: [], ambiguous: [] };
    plans = [{ ...plan, id: "yoga", name: "Kelas Yoga", amount: 150_000, next_due_date: "2026-11-01" }];
    const base = vi.mocked(api.get).getMockImplementation()!;
    vi.mocked(api.get).mockImplementation(async (path: string) => {
      if (path.startsWith("/credit/bills?")) {
        return { ok: true, due_dates_unavailable: [], bills: [
          { account_id: "bca-cc", account_name: "Kartu BCA", due_date: "2026-10-30", statement_date: "2026-10-15", amount: 1_250_000, paid: 0,
            left_to_pay: 1_250_000, status: "overdue", settled_on: null },
          { account_id: "lunas", account_name: "Lunas", due_date: "2026-11-02", statement_date: "2026-10-15", amount: 90_000, paid: 90_000,
            left_to_pay: 0, status: "paid", settled_on: "2026-11-01" },
        ] };
      }
      return base(path);
    });
    const openMovementCapture = vi.fn();
    const workspace = { setHeader: () => {}, openMovementCapture } as unknown as WorkspaceValue;
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
    renderWithIntl(
      <QueryClientProvider client={queryClient}>
        <WorkspaceContext.Provider value={workspace}>
          <ShortcutProvider>
            <BerandaPage />
          </ShortcutProvider>
        </WorkspaceContext.Provider>
      </QueryClientProvider>,
    );
    const section = await screen.findByRole("region", { name: "Perlu tindakan" });
    await waitFor(() => expect(rowTexts(section)[0]).toBe("Tagihan Kartu BCALewat jatuh tempo · KreditRp 1.250.000"));
    expect(rowTexts(section)[1]).toContain("Kelas Yoga");
    expect(section).not.toHaveTextContent("Lunas");
    await userEvent.setup().click(within(section).getByRole("button", { name: /Tagihan Kartu BCA/ }));
    expect(openMovementCapture).toHaveBeenCalledWith({ targetAccountId: "bca-cc", amount: 1_250_000 });
    expect(api.post).not.toHaveBeenCalled();
  });

  it("lists the first three items: the question, the awaiting transfers, then the group, with Buka Tinjau and the count", async () => {
    await beranda();
    const section = region("Perlu tindakan");
    await waitFor(() => expect(rowTexts(section)).toHaveLength(3));
    expect(rowTexts(section)).toEqual([
      "QRIS 0812-xxxxBelum dikenali · hari ini 16.05−Rp 45.000",
      "Pasangkan 2 pindah saldoPindah saldo belum lengkap · RDN Contoh",
      "Toko Serba AdaPerlu jawaban · 1 transaksi · 1 Nov 19.20−Rp 312.000",
    ]);
    const rows = within(section).getAllByRole("link").filter((link) => link.classList.contains("row"));
    expect(rows.map((row) => row.getAttribute("href"))).toEqual([
      "/review?item=qris#review-questions", "/review?item=rdn-1#review-awaiting", "/review?item=toko#review-groups",
    ]);
    // The plan due tomorrow ranks last and is reached through the bell and Target & Tagihan.
    expect(section).not.toHaveTextContent("Streamio");
    expect(within(section).getByRole("link", { name: "Buka Tinjau · 4" })).toHaveAttribute("href", "/review");
    expect(section).not.toHaveTextContent(/menunggu jawaban|dicatat otomatis|Jawab|Selesai/);
    expect(section.querySelector(".ws-act, .ws-pill")).toBeNull();
    expect(section.querySelectorAll(".r-ico svg[aria-hidden=true]")).toHaveLength(3);
  });

  it("ranks overdue and due-today plans above the automatic-link check and the pairing row", async () => {
    plans = [{ ...plan, id: "yoga", name: "Kelas Yoga", amount: 150_000, next_due_date: "2026-10-31" }, { ...plan, id: "spay", name: "Tagihan SPayLater",
      amount: 434_000, next_due_date: "2026-11-02" }, { ...plan, next_due_date: "2026-11-03" }];
    reviewQueue = { ...queue, groups: [] };
    const base = vi.mocked(api.get).getMockImplementation()!;
    const linked = { rule_id: "auto", scheduled_for: "2026-11-01", linked_at: "2026-11-01T03:00:00Z", name: "Streaming Contoh", amount: 65_000,
      type: "expense", transaction_id: "kopi", transaction_date: "2026-11-01T02:00:00Z", account_name: "Dompet Digital" };
    vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/recurring/pending" ? { rules: [], recent_auto_links: [linked] } : base(path)));
    await beranda();
    const section = region("Perlu tindakan");
    await waitFor(() => expect(rowTexts(section)).toEqual([
      "QRIS 0812-xxxxBelum dikenali · hari ini 16.05−Rp 45.000",
      "Kelas YogaLewat jatuh tempo · RencanaRp 150.000",
      "Tagihan SPayLaterJatuh tempo hari ini · RencanaRp 434.000",
    ]));
    expect(section).not.toHaveTextContent(/ditautkan otomatis|Pasangkan|Streamio/);
  });

  it("shows the automatic-link check and an upcoming plan once nothing ranks above them", async () => {
    reviewQueue = { ...queue, questions: [], groups: [], awaiting: [] };
    const base = vi.mocked(api.get).getMockImplementation()!;
    const linked = { rule_id: "auto", scheduled_for: "2026-11-01", linked_at: "2026-11-01T03:00:00Z", name: "Streaming Contoh", amount: 65_000,
      type: "expense", transaction_id: "kopi", transaction_date: "2026-11-01T02:00:00Z", account_name: "Dompet Digital" };
    vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/recurring/pending" ? { rules: [], recent_auto_links: [linked] } : base(path)));
    await beranda();
    const section = region("Perlu tindakan");
    await waitFor(() => expect(rowTexts(section)).toEqual(["1 rencana ditautkan otomatisCek dan batalkan kalau keliru", "StreamioBesok · RencanaRp 65.000"]));
    expect(within(section).getByRole("link", { name: /^Streamio/ })).toHaveAttribute("href", "/goals");
  });

  it("opens Rencana jatuh tempo from a plan due today, as a centered dialog", async () => {
    plans = [{ ...plan, next_due_date: "2026-11-02" }];
    reviewQueue = { ...queue, counts: { ...queue.counts, attention: 0 }, questions: [], groups: [], awaiting: [] };
    const user = userEvent.setup();
    await beranda();
    const section = region("Perlu tindakan");
    const row = await within(section).findByRole("button", { name: /^Streamio/ });
    expect(row).toHaveTextContent("StreamioJatuh tempo hari ini · RencanaRp 65.000");
    expect(row.querySelector(".c-warning")).toHaveTextContent("Jatuh tempo hari ini");
    await user.click(row);
    const dialog = await screen.findByRole("dialog", { name: /^Rencana jatuh tempo/ });
    // A 560 px ShellDialog, a bottom sheet below 768 px (apply-markas-catat D20).
    expect(dialog.tagName).toBe("DIALOG");
    expect(dialog).toHaveClass("shell-dialog");
    expect(dialog.style.getPropertyValue("--dw")).toBe("560px");
  });

  it("names held notifications, which have no transaction to open", async () => {
    plans = [];
    reviewQueue = { ...queue, counts: { ...queue.counts, attention: 2, held: 2, retrying: 1 }, questions: [], groups: [], awaiting: [] } as typeof queue;
    await beranda();
    const section = region("Perlu tindakan");
    await waitFor(() => expect(rowTexts(section)).toEqual(["2 notifikasi belum dicatatLihat alasannya dan pilih tindakan"]));
    expect(within(section).getByRole("link", { name: /^2 notifikasi belum dicatat/ })).toHaveAttribute("href", "/review?folder=catat");
    expect(within(section).getByRole("link", { name: "Buka Tinjau · 2" })).toBeInTheDocument();
  });

  it("says nothing waits in one line, with Buka Tinjau without a count", async () => {
    plans = [];
    reviewQueue = { ...queue, counts: { ...queue.counts, attention: 0 }, questions: [], groups: [], awaiting: [] };
    await beranda();
    const section = region("Perlu tindakan");
    expect(await within(section).findByText("Tidak ada yang perlu dijawab.")).toHaveClass("t-body");
    expect(within(section).getByRole("link", { name: "Buka Tinjau" })).toHaveAttribute("href", "/review");
    expect(section.querySelector(".list")).toBeNull();
  });

  it("says when the Tinjau list cannot be loaded", async () => {
    plans = [];
    reviewQueue = new Error("boom") as unknown as typeof queue;
    await beranda();
    expect(await within(region("Perlu tindakan")).findByText("Daftar Tinjau belum bisa dimuat.")).toBeInTheDocument();
  });
});

describe("Aktivitas terbaru", () => {
  it("lists today's answered rows under a day heading, one line each, with the time, status and signed amount", async () => {
    await beranda();
    const section = region("Aktivitas terbaru");
    await waitFor(() => expect(rowTexts(section)).toHaveLength(3));
    expect(within(section).getByRole("heading", { level: 3, name: "Senin, 2 November · hari ini" })).toBeInTheDocument();
    expect(section.querySelector(".sec-h .aside")).toHaveTextContent("hari ini dan kemarin · 3");
    // The waiting QRIS row is in Perlu tindakan, not here.
    expect(section).not.toHaveTextContent("QRIS");
    const topup = within(section).getByRole("button", { name: /Top up Reksa Dana A/ });
    expect(topup.querySelector(".r-amt .t-amt")).toHaveClass("c-invest");
    expect(topup.querySelector(".r-amt")).toHaveTextContent(/^Rp 250\.000$/);
    // A top-up's pillar column names its saving direction from the server; this row changes none: "Pindah saldo"
    // beside the investment dot (improve-ledger-readability D2).
    expect(topup.querySelector(".r-pillar")).toHaveTextContent("Pindah saldo");
    expect(topup.querySelector(".r-pillar .dot")).toHaveStyle({ background: "var(--inv-solid)" });
    expect(topup.querySelector(".ws-ava")).toBeNull();
    const movement = within(section).getByRole("button", { name: /Bank Utama → Dompet Digital/ });
    expect(movement.querySelector(".r-amt .t-amt")).toHaveClass("c-transfer");
    expect(movement.querySelector(".r-pillar")).toHaveTextContent("Pindah saldo");
    expect(section).not.toHaveTextContent("—");
    expect(section).not.toHaveTextContent("Tidak dihitung");
    expect(movement.querySelector(".ph-only")).toHaveTextContent("09.12 · Pindah saldo");
    const kopi = within(section).getByRole("button", { name: /Kopi Pagi/ });
    expect(kopi.querySelector(".r-time")).toHaveTextContent("07.45");
    expect(kopi.querySelector(".r-meta.dt-only")).toHaveTextContent("Dompet Digital");
    expect(kopi.querySelector(".ph-only")).toHaveTextContent("07.45 · Keinginan");
    expect(kopi.querySelector(".r-pillar")).toHaveTextContent("Keinginan");
    const amount = kopi.querySelector(".r-amt .t-amt")!;
    expect(amount).toHaveTextContent("−Rp 32.000");
    // Spending is red on Beranda too (owner feedback 1, D29).
    expect(amount.className).toBe("t-amt c-expense");
    expect(within(section).getByRole("link", { name: "Semua transaksi" })).toHaveAttribute("href", "/ledger");
  });

  it("puts yesterday's rows under their own heading and keeps eight rows at most", async () => {
    const yesterday = Array.from({ length: 9 }, (_, index) => ({
      id: `y${index}`, type: "expense", amount: 10_000 + index, name: null, merchant: `Warung ${index}`, account_id: "dw", account_name: "Pocket",
      account_parent_name: "Jago", date: `2026-11-01T1${index}:00:00Z`, kakeibo_type: "need", review_status: "reviewed",
    }));
    activityRows = [...recent, ...yesterday.reverse()];
    await beranda();
    const section = region("Aktivitas terbaru");
    await waitFor(() => expect(rowTexts(section)).toHaveLength(8));
    expect(within(section).getAllByRole("heading", { level: 3 }).map((heading) => heading.textContent)).toEqual([
      "Senin, 2 November · hari ini", "Minggu, 1 November · kemarin",
    ]);
    expect(within(section).getByRole("button", { name: /Warung 8/ }).querySelector(".r-meta.dt-only")).toHaveTextContent("Jago · Pocket");
  });

  it("opens the shared transaction dialog for a row and returns focus to it", async () => {
    const user = userEvent.setup();
    await beranda();
    const opener = await within(region("Aktivitas terbaru")).findByRole("button", { name: /Kopi Pagi/ });
    await user.click(opener);
    const drawer = await screen.findByRole("dialog", { name: /^Kopi Pagi/ });
    expect(await within(drawer).findByText("Diklasifikasikan")).toBeInTheDocument();
    expect(within(drawer).getByRole("button", { name: "Tandai sudah dicek" })).toBeInTheDocument();
    expect(within(drawer).getByRole("button", { name: "Hapus" })).toBeInTheDocument();
    await user.click(within(drawer).getByRole("button", { name: "Tutup detail" }));
    await waitFor(() => expect(screen.queryByRole("dialog", { name: /^Kopi Pagi/ })).not.toBeInTheDocument());
    expect(opener).toHaveFocus();
  });

  it("says a row deleted elsewhere is gone", async () => {
    const user = userEvent.setup();
    await beranda();
    const base = vi.mocked(api.get).getMockImplementation()!;
    const { ApiError } = await import("@/lib/api");
    vi.mocked(api.get).mockImplementation(async (path: string) => {
      if (path === "/transactions/kopi") throw new ApiError(404, "Transaction not found");
      return base(path);
    });
    await user.click(await within(region("Aktivitas terbaru")).findByRole("button", { name: /Kopi Pagi/ }));
    expect(await screen.findByText(/Transaksi ini sudah tidak ada/)).toBeInTheDocument();
  });

  it("titles movements in the direction the money moved, with each pocket's bank, and marks an unpaired leg", async () => {
    const movement = { type: "expense", amount: 300_000, name: "", category_name: "Internal Movement", category_system_key: "internal_movement", review_status: "reviewed", date: "2026-11-02T01:00:00Z" };
    activityRows = [
      { ...movement, id: "pair-out", account_id: "main", account_name: "Main Pocket", account_parent_name: "Jago", movement_id: "p1",
        movement_role: "outbound", partner_id: "pair-in", transfer_target_account_name: "ATM", transfer_target_account_parent_name: "BCA" },
      { ...movement, id: "pair-in", type: "income", account_id: "atm", account_name: "ATM", account_parent_name: "BCA", movement_id: "p1",
        movement_role: "inbound", partner_id: "pair-out", transfer_target_account_name: "Main Pocket", transfer_target_account_parent_name: "Jago" },
      { ...movement, id: "unpaired", type: "income", amount: 120_000, account_id: "main", account_name: "Main Pocket", account_parent_name: "Jago",
        name: "Pindah uang dari BCA", date: "2026-11-02T02:00:00Z" },
    ];
    await beranda();
    const section = region("Aktivitas terbaru");
    await waitFor(() => expect(rowTexts(section)).toHaveLength(2));
    expect(within(section).getByRole("button", { name: /Jago · Main Pocket → BCA · ATM/ })).toBeInTheDocument();
    // A transfer is titled by its note, and the missing side is said in its meta (owner feedback 2).
    const unpaired = within(section).getByRole("button", { name: /Pindah uang dari BCA/ });
    expect(unpaired.querySelector(".r-meta.dt-only .c-warning")).toHaveTextContent("Pasangan belum ditemukan");
    expect(unpaired.querySelector(".ph-only .c-warning")).toHaveTextContent("Pasangan belum ditemukan");
  });

  it("says when there is no activity", async () => {
    activityRows = [];
    await beranda();
    expect(await within(region("Aktivitas terbaru")).findByText("Belum ada transaksi hari ini dan kemarin.")).toBeInTheDocument();
  });
});

describe("Beranda context panel", () => {
  it("shows Kekayaan bersih with aset and utang, credit owed included, as one link to Rekening & Kantong", async () => {
    const base = previewSummary();
    summary = { ...base, net_worth: { ...base.net_worth, total: 45_860_000, credit_owed: 470_000, dana_investasi: 1_200_000 } };
    await beranda();
    const net = within(panel()).getByRole("link", { name: /^Kekayaan bersih/ });
    expect(net).toHaveAttribute("href", "/accounts");
    expect(net.querySelector(".t-fig")).toHaveTextContent("Rp 45.860.000");
    const assets = base.net_worth.liquid + 1_200_000 + base.net_worth.investment;
    expect(net).toHaveTextContent(`aset Rp ${assets.toLocaleString("id-ID")} · utang Rp 2.870.000`);
    expect(within(net).queryByRole("button")).not.toBeInTheDocument();
  });

  it("keeps an unknown Ketahanan Dana unknown with its reason, without a number of months or a sentinel", async () => {
    await beranda();
    const dana = within(panel()).getByRole("link", { name: /^Ketahanan Dana/ });
    await waitFor(() => expect(dana).toHaveTextContent("Belum bisa dihitung"));
    expect(dana).toHaveTextContent("Belum diketahui: belum ada periode lengkap");
    expect(dana.textContent).not.toMatch(/\d+ bulan|999/);
    expect(dana).toHaveAttribute("href", "/goals");
  });

  it.each([
    ["dana darurat", undefined],
    ["saldo kas", "all_liquid"],
  ])("states Ketahanan Dana in one line with %s and the target in months", async (word, basis) => {
    overview = { kpis: { runway_status: "healthy", coverage_months: 6.1, runway_months: 6.1, runway_days: 183, emergency_fund_balance: 20_412_400,
      monthly_primary_expense: 3_346_000, target_months: 6, target_amount: 19_963_800, emergency_balance_basis: basis, essential_cost: { method: "median" } } };
    await beranda();
    const dana = within(panel()).getByRole("link", { name: /^Ketahanan Dana/ });
    await waitFor(() => expect(dana).toHaveTextContent("6,1 bulan biaya pokok"));
    expect(dana).toHaveTextContent(`${word} Rp 20.412.400 · target 6 bulan`);
    expect(dana).not.toHaveTextContent("Rp 19.963.800");
    expect(dana.querySelector(".ws-bar, .prog")).toBeNull();
  });

  it("says when Ketahanan Dana cannot be loaded", async () => {
    overview = new Error("boom");
    await beranda();
    expect(await within(panel()).findByText("Ketahanan Dana belum bisa dimuat.")).toBeInTheDocument();
  });

  it("lists the five Kakeibo buckets with ledger links, no total and no Tabungan row", async () => {
    await beranda();
    const rows = [...panel().querySelectorAll(".kk-row")];
    expect(rows.map((row) => row.textContent)).toEqual([
      "KebutuhanRp 1.420.000", "KeinginanRp 610.000", "BudayaRp 245.000", "Tak TerdugaRp 89.500", "Belum diklasifikasiRp 0",
    ]);
    expect(within(panel()).getByRole("heading", { name: "Kakeibo siklus ini" })).toBeInTheDocument();
    expect(within(panel()).getByRole("link", { name: "Analisis" })).toHaveAttribute("href", "/insights");
    expect(within(panel()).getByRole("link", { name: "Belum diklasifikasi" })).toHaveAttribute("href", "/ledger?period=cycle&kakeibo=unclassified");
    expect(panel()).not.toHaveTextContent(/Tabungan|Pengeluaran|Perlu dipilih/);
  });

  it("opens the classification of the period when unclassified spending exists", async () => {
    const base = previewSummary();
    summary = { ...base, spending: { ...base.spending, lines: base.spending.lines.map((line) => (line.key === "unclassified" ? { ...line, amount: 40_000 } : line)) } };
    await beranda();
    const row = [...panel().querySelectorAll(".kk-row")][4] as HTMLElement;
    expect(row).toHaveTextContent("Belum diklasifikasiRp 40.000Perlu dipilih");
    expect(within(row).getByRole("link", { name: "Perlu dipilih" })).toHaveAttribute("href", `/laporan?lengkapi=1&basis=${summary.period.basis}&start=${summary.period.start_date}`);
    expect(within(row).getByRole("link", { name: "Belum diklasifikasi" })).toHaveAttribute("href", "/ledger?period=cycle&kakeibo=unclassified");
  });
});

describe("Beranda composition, loading and failure", () => {
  it("keeps the DOM in the reading order at every width: hero, Perlu tindakan, Aktivitas terbaru, then the panel", async () => {
    const { hero } = await beranda();
    const order = [hero, region("Perlu tindakan"), region("Aktivitas terbaru"), panel()];
    order.slice(1).forEach((element, index) => {
      expect(order[index].compareDocumentPosition(element) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    });
    expect(document.querySelector(".cols > .stack")!.children).toHaveLength(3);
  });

  it("shows busy placeholders of the final layout without any amount while loading", async () => {
    vi.mocked(api.get).mockImplementation(() => new Promise(() => {}));
    renderBeranda();
    const busy = document.querySelector('[aria-busy="true"]')!;
    expect(busy).toHaveClass("cols");
    expect(busy.querySelectorAll(".skel").length).toBeGreaterThan(10);
    expect(busy.querySelector(".hero-skel .legend")).not.toBeNull();
    expect(busy.querySelectorAll(".panel .panel-block")).toHaveLength(3);
    expect(document.body).not.toHaveTextContent(/Rp/);
    expect(document.querySelector(".animate-pulse")).toBeNull();
  });

  it("says the figures could not be loaded in the hero's place, shows no Rp 0, and keeps the blocks with their own data", async () => {
    summary = new Error("boom");
    const user = userEvent.setup();
    renderBeranda();
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveClass("error-box");
    expect(alert).toHaveTextContent("Angka Beranda belum dapat dimuat");
    expect(alert).toHaveTextContent("Saldo dan transaksi tetap aman; coba muat lagi.");
    expect(await screen.findByRole("region", { name: "Perlu tindakan" })).toBeInTheDocument();
    expect(await screen.findByRole("region", { name: "Aktivitas terbaru" })).toBeInTheDocument();
    expect(within(panel()).getByRole("link", { name: /^Ketahanan Dana/ })).toBeInTheDocument();
    expect(panel()).not.toHaveTextContent(/Kekayaan bersih|Kakeibo/);
    expect(screen.queryByRole("region", { name: "Aman dipakai" })).not.toBeInTheDocument();
    expect(document.body).not.toHaveTextContent("Rp 0");
    expect((await axe(document.body)).violations).toHaveLength(0);
    summary = previewSummary();
    await user.click(within(alert).getByRole("button", { name: "Coba lagi" }));
    expect(await screen.findByRole("region", { name: "Aman dipakai" })).toHaveTextContent("Rp 4.922.000");
  });

  it("has no axe violations in the normal state", async () => {
    const { container } = await beranda();
    await waitFor(() => expect(rowTexts(region("Aktivitas terbaru"))).toHaveLength(3));
    expect((await axe(container)).violations).toHaveLength(0);
  });

  it("hides every Beranda figure behind Rp •••••• named Disembunyikan, also in the Rincian, with no axe violation", async () => {
    display.hidden = true;
    const { container, hero } = await beranda();
    await waitFor(() => expect(rowTexts(region("Aktivitas terbaru"))).toHaveLength(3));
    const figures = [...document.querySelectorAll(".t-hero, .t-fig, .t-amt")];
    expect(figures.length).toBeGreaterThan(14);
    for (const figure of figures) {
      expect(figure.querySelector('[role="img"][aria-label="Disembunyikan"]') ?? figure.closest('[role="img"][aria-label="Disembunyikan"]') ?? figure).toHaveTextContent("Rp ••••••");
    }
    // The hero figure and its three supporting figures.
    expect(within(hero).getAllByRole("img", { name: "Disembunyikan" }).length).toBe(4);
    expect(within(hero).getByRole("img", { name: /^Uang harian/ })).toHaveAccessibleName(/^Uang harian Rp ••••••: Tagihan kredit 17%/);
    for (const row of [...document.querySelectorAll(".row")]) expect(row.querySelector(".r-amt")?.textContent ?? "").not.toMatch(/\d/);
    expect((await axe(container)).violations).toHaveLength(0);
    const { dialog } = await openRincian(hero);
    expect(within(dialog).getAllByRole("img", { name: "Disembunyikan" }).length).toBeGreaterThanOrEqual(4);
    expect((await axe(document.body)).violations).toHaveLength(0);
  });
});

describe("Beranda in English (add-language-system)", () => {
  const en = testWords("en");

  async function englishBeranda() {
    const view = renderBeranda("en");
    const hero = await screen.findByRole("region", { name: "Safe to spend" });
    await screen.findByRole("region", { name: "Recent activity" });
    await screen.findByRole("region", { name: "Needs action" });
    return { ...view, hero };
  }

  it("writes the title line for a cycle, an unknown salary date and the month fallback", () => {
    expect(headerFor(previewSummary(), NOW, en)).toEqual({ title: "Monday, 2 November", subtitle: "Pay cycle 25 Oct – 24 Nov · day 9" });
    const base = previewSummary();
    const unknown = { ...base, scheduled: { ...base.scheduled, window_basis: "next_30_days" as const, window_end: "2026-12-01" } };
    expect(headerFor(unknown, NOW, en).subtitle).toBe("Pay cycle since 25 Oct · day 9");
    const month: CycleSummary = { ...base, period: { ...base.period, basis: "month", start_date: "2026-11-01", cycle_offset_basis: "month" } };
    expect(headerFor(month, NOW, en).subtitle).toBe("November · pay cycle not available yet");
    expect(headerFor(previewSummary(), NOW, testWords("en", "US")).title).toBe("Monday, November 2");
  });

  it("shows the hero, its line, captions and figures in plain English with identical amounts", async () => {
    const { hero } = await englishBeranda();
    expect(hero.querySelector(".t-hero")).toHaveTextContent("Rp 4.922.000");
    expect(hero.querySelector(".hero-sub")).toHaveTextContent(/^23 days until payday on 25 Nov$/);
    expect(figureOf(hero, "Income")).toHaveTextContent("IncomeRp 9.800.000Salary 25 Oct");
    expect(figureOf(hero, "Spending")).toHaveTextContent("SpendingRp 2.364.500since salary on 25 Oct");
    expect(figureOf(hero, "Saved & invested")).toHaveTextContent("Saved & investedRp 800.000Savings went up");
    expect(figureOf(hero, "Scheduled")).toBeUndefined();
    expect(within(hero).getByRole("img")).toHaveAccessibleName(
      "Everyday money Rp 8.035.500: Credit bills 17%, Scheduled 21%, Safe to spend 61%",
    );
    const button = within(hero).getByRole("button", { name: "Safe to spend breakdown" });
    expect(button).toHaveTextContent(/^Breakdown$/);
  });

  it("uses the singular for one day left", async () => {
    const base = previewSummary();
    summary = { ...base, safe_to_spend: { ...base.safe_to_spend, days_left: 1 } };
    const { hero } = await englishBeranda();
    expect(hero.querySelector(".hero-sub")).toHaveTextContent(/^1 day until payday on 25 Nov$/);
  });

  it("says what is short in English", async () => {
    const base = previewSummary();
    summary = { ...base, safe_amount: { ...base.safe_amount, amount: 0, short_by: 300_000 } };
    const { hero } = await englishBeranda();
    expect(hero.querySelector(".hero-sub")).toHaveTextContent("Rp 300.000 short of credit bills and plans");
  });

  it("lists the Breakdown in English, with names as stored", async () => {
    const { hero } = await englishBeranda();
    const user = userEvent.setup();
    await user.click(within(hero).getByRole("button", { name: "Safe to spend breakdown" }));
    const dialog = await screen.findByRole("dialog", { name: "Safe to spend" });
    expect(dialog).toHaveTextContent("Calculation breakdown");
    expect(dialog).toHaveTextContent("Money in everyday pockets, less everything owed on credit and the plans paid from everyday money before payday.");
    expect(rowTexts(dialog)).toEqual([
      "Everyday moneyRp 8.035.500", "Credit bills−Rp 1.400.000", "Scheduled until 24 Nov−Rp 1.713.500", "Safe to spendRp 4.922.000",
    ]);
    expect(dialog).toHaveTextContent("Next salary expected on 25 November, based on salaries confirmed on 25 Aug, 25 Sep, 25 Oct.");
    await user.click(within(dialog).getByRole("button", { name: /^Everyday money/ }));
    expect(dialog).toHaveTextContent("Bank Utama · Utama");
    await user.click(within(dialog).getByRole("button", { name: /^Credit bills/ }));
    expect(dialog).toHaveTextContent("due 11 Nov");
    await user.click(within(dialog).getByRole("button", { name: /^Scheduled until/ }));
    expect(dialog).toHaveTextContent("Bill: Streamio");
    expect(dialog).toHaveTextContent("Goal deposit: Liburan Lombok");
    expect(within(dialog).getByRole("link", { name: "See in Accounts & Pockets" })).toHaveAttribute("href", "/accounts");
    expect(within(dialog).getByRole("button", { name: "Close breakdown" })).toBeInTheDocument();
  });

  it("words the context panel, Needs action and Recent activity in English", async () => {
    await englishBeranda();
    const side = screen.getByRole("complementary", { name: "Money summary" });
    expect(side).toHaveTextContent("Net worth");
    expect(side).toHaveTextContent(/assets Rp [\d.]+ · debts Rp [\d.]+/);
    expect(side).toHaveTextContent("Safety net");
    expect(side).toHaveTextContent("Cannot be calculated yet");
    expect(side).toHaveTextContent("Unknown: no complete period yet and no budget on Needs categories.");
    expect(side).toHaveTextContent("Kakeibo this cycle");
    for (const name of ["Needs", "Wants", "Culture", "Unexpected", "No pillar yet"]) expect(within(side).getByRole("link", { name })).toBeInTheDocument();
    const todo = region("Needs action");
    expect(within(todo).getByRole("link", { name: "Open Review · 4" })).toBeInTheDocument();
    expect(todo).toHaveTextContent("QRIS 0812-xxxx");
    expect(todo).toHaveTextContent("Not recognized · today 16.05");
    expect(todo).toHaveTextContent("Pair 2 transfers");
    expect(todo).toHaveTextContent("Transfer not complete · RDN Contoh");
    const activity = region("Recent activity");
    expect(activity).toHaveTextContent("Monday, 2 November · today");
    expect(activity).toHaveTextContent("Investment top-up");
    expect(activity).toHaveTextContent("Kopi Pagi");
    expect(within(activity).getByRole("link", { name: "All transactions" })).toBeInTheDocument();
  });

  it("puts no lang override on user data such as a transaction's name", async () => {
    await englishBeranda();
    const title = screen.getByText("Kopi Pagi");
    expect(title.closest("[lang]")).toBeNull();
  });

  it("shows every figure as the same string in both languages", async () => {
    const figures = () => (document.body.textContent ?? "").match(/[−+-]?Rp\s?[\d.]+|\b\d{1,2}[.:]\d{2}\b|\b\d{1,2} (?:Jan|Feb|Mar|Apr|Mei|May|Jun|Jul|Agu|Aug|Sep|Okt|Oct|Nov|Des|Dec)\b/g) ?? [];
    const indonesian = renderBeranda("id");
    await screen.findByRole("region", { name: "Aktivitas terbaru" });
    await screen.findByRole("region", { name: "Perlu tindakan" });
    const money = (list: string[]) => list.filter((item) => item.includes("Rp"));
    const idFigures = money(figures());
    indonesian.unmount();
    await englishBeranda();
    expect(money(figures())).toEqual(idFigures);
    expect(idFigures.length).toBeGreaterThan(14);
  });

  it("changes number and date style with the region, never the words", async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    renderWithIntl(
      <QueryClientProvider client={queryClient}>
        <RegionProvider value={{ region: "US", currency: "IDR", rate: 16000 }}>
          <ShortcutProvider>
            <BerandaPage />
          </ShortcutProvider>
        </RegionProvider>
      </QueryClientProvider>,
      { language: "en" },
    );
    const hero = await screen.findByRole("region", { name: "Safe to spend" });
    expect(hero.querySelector(".t-hero")).toHaveTextContent(/^Rp 4,922,000$/);
    expect(hero.querySelector(".hero-sub")).toHaveTextContent(/^23 days until payday on Nov 25$/);
    expect(figureOf(hero, "Spending")).toHaveTextContent("SpendingRp 2,364,500since salary on Oct 25");
    expect(headerFor(previewSummary(), new Date("2026-11-05T03:00:00Z"), testWords("en", "US")).title).toBe("Thursday, November 5");
  });

  it("has no axe violations in English", async () => {
    const { container } = await englishBeranda();
    vi.useRealTimers();
    expect((await axe(container)).violations).toHaveLength(0);
  });
});

describe("Beranda figures open their detail (open-beranda-figures)", () => {
  it("links Masuk, Pengeluaran and Ditabung & investasi to Transaksi for the cycle", async () => {
    const { hero } = await beranda();
    const links = within(hero).getAllByRole("link");
    expect(links.map((link) => link.getAttribute("href"))).toEqual([
      "/ledger?period=cycle&type=income",
      "/ledger?period=cycle&type=expense",
      "/ledger?period=cycle&type=saving",
    ]);
    expect(links[1]).toHaveAccessibleName(/^Pengeluaran .* Buka di Transaksi$/);
    expect(within(hero).queryByRole("button", { name: /Tagihan kredit/ })).not.toBeInTheDocument();
  });

  it("uses the month when Beranda reads a calendar month", async () => {
    const base = previewSummary();
    summary = { ...base, period: { ...base.period, basis: "month" } };
    const { hero } = await beranda();
    expect(within(hero).getAllByRole("link").map((link) => link.getAttribute("href"))).toEqual([
      "/ledger?period=month&type=income",
      "/ledger?period=month&type=expense",
      "/ledger?period=month&type=saving",
    ]);
  });
});

describe("Tagihan kredit (open-beranda-figures)", () => {
  const spaylater = {
    id: "spay", name: "Spaylater", type: "credit", balance: -3_046_014, credit_owed: 3_046_014, credit_limit: 5_000_000, limit_left: 1_953_986,
    over_limit: false, payment_day: 11, statement_day: 1, is_archived: false, created_at: "2026-11-01T00:00:00Z",
    next_due: { due_date: "2026-12-11", amount: 3_046_014, left_to_pay: 3_046_014, status: "open" },
  };
  const kredivo = {
    id: "kredivo", name: "Kredivo", type: "credit", balance: -2_200_000, credit_owed: 2_200_000, credit_limit: null, limit_left: null,
    over_limit: false, payment_day: 20, statement_day: null, is_archived: false, created_at: "2026-01-01T00:00:00Z",
    next_due: { due_date: "2026-11-20", amount: 400_000, left_to_pay: 400_000, status: "upcoming" },
  };
  const purchase = (id: string, day: string, name: string, amount: number) => ({
    id, date: `${day}T05:00:00Z`, type: "expense", amount, name, merchant: null, account_id: "spay", account_name: "Spaylater",
    account_parent_name: null, category_name: "Makanan & Minuman", category_system_key: null, kakeibo_type: "need", review_status: "reviewed",
    credit: { role: "purchase", account_name: "Spaylater", installment_count: 1, installments_settled: 0, next_due_date: "2026-12-11", settled_on: null },
  });
  const item = (day: string, left: number) => ({ kind: "purchase", transaction_id: null, date: day, due_date: "2026-12-11", installment: { number: 1, count: 1 },
    amount: left, left_to_pay: left, settled_on: null, days_to_settle: null, settled_on_time: null });
  const overview = (bills: unknown[]) => ({ due_dates_unavailable: false, next_due: null, bills, totals: { spent_on_credit: 0, paid_to_credit: 0, items_settled: 0, items_settled_on_time: 0 } });

  beforeEach(() => {
    accounts = [{ id: "bca", name: "BCA", type: "bank", balance: 500_000, is_archived: false, created_at: "2026-01-01T00:00:00Z" }, kredivo, spaylater];
    creditOverviews = {
      spay: overview([{ due_date: "2026-12-11", statement_date: "2026-12-01", amount: 3_046_014, paid: 0, left_to_pay: 3_046_014, status: "open", settled_on: null,
        items: [item("2026-11-04", 487_410), item("2026-11-11", 47_619)] }]),
      kredivo: overview([]),
    };
    creditRows = {
      spay: [purchase("p2", "2026-11-11", "beli pedigree", 47_619), purchase("p1", "2026-11-04", "makan haidilao", 487_410)],
    };
  });

  it("sums what the credit accounts owe with the nearest bill, beside the other figures", async () => {
    const { hero } = await beranda();
    const figure = await within(hero).findByRole("button", { name: /Tagihan kredit/ });
    expect(figure).toHaveTextContent("Rp 5.246.014");
    expect(figure).toHaveTextContent("Rp 5.246.014jatuh tempo 20 Nov");
    expect(figure).toHaveAttribute("aria-haspopup", "dialog");
    expect(hero.querySelector(".legend")).toHaveClass("has-credit");
    expect(within(hero).getByRole("img", { name: /Tagihan kredit/ })).toBeInTheDocument();
  });

  it("opens one section per account, most owed first, with its rows from the oldest unpaid purchase, oldest first", async () => {
    const { hero } = await beranda();
    vi.useRealTimers();
    const user = userEvent.setup();
    await user.click(await within(hero).findByRole("button", { name: /Tagihan kredit/ }));
    const dialog = await screen.findByRole("dialog", { name: "Tagihan kredit" });
    expect(within(dialog).getByText("Sudah dikurangi dari Aman dipakai")).toBeInTheDocument();
    const sections = [...dialog.querySelectorAll<HTMLElement>("section.credit-running")];
    expect(sections.map((section) => section.getAttribute("aria-labelledby") && within(section).getByRole("heading", { level: 3 }).textContent)).toEqual(["Spaylater", "Kredivo"]);
    expect(sections[0]).toHaveAccessibleName("Spaylater");
    const spay = sections[0];
    expect(within(spay).getByText("Utang Rp 3.046.014")).toBeInTheDocument();
    expect(within(spay).getByText("Sisa limit Rp 1.953.986")).toBeInTheDocument();
    await waitFor(() => expect(rowTexts(spay)).toHaveLength(2));
    expect(rowTexts(spay)[0]).toContain("makan haidilao");
    expect(rowTexts(spay)[1]).toContain("beli pedigree");
    expect(vi.mocked(api.get)).toHaveBeenCalledWith("/transactions?account_id=spay&limit=200&from_date=2026-11-04T00%3A00%3A00%2B07%3A00");
    expect(within(sections[1]).getByText("Tidak ada tagihan berjalan")).toBeInTheDocument();
    expect(within(sections[1]).getByRole("link", { name: "Lihat semua di Transaksi" })).toHaveAttribute("href", "/ledger?account=kredivo");
    expect((await axe(dialog)).violations).toHaveLength(0);
    await user.keyboard("{Escape}");
    await waitFor(() => expect(within(hero).getByRole("button", { name: /Tagihan kredit/ })).toHaveFocus());
  });

  it("keeps the other sections usable when one account's rows fail", async () => {
    creditRows = { spay: new Error("down") };
    creditOverviews.kredivo = overview([{ due_date: "2026-11-20", statement_date: "2026-11-01", amount: 400_000, paid: 0, left_to_pay: 400_000, status: "upcoming",
      settled_on: null, items: [item("2026-10-20", 400_000)] }]);
    creditRows.kredivo = [{ ...purchase("k1", "2026-10-20", "cicilan homegym", 400_000), account_id: "kredivo", account_name: "Kredivo" }];
    const { hero } = await beranda();
    vi.useRealTimers();
    const user = userEvent.setup();
    await user.click(await within(hero).findByRole("button", { name: /Tagihan kredit/ }));
    const dialog = await screen.findByRole("dialog", { name: "Tagihan kredit" });
    const [spay, kredivoSection] = [...dialog.querySelectorAll<HTMLElement>("section.credit-running")];
    expect(await within(spay).findByRole("alert")).toHaveTextContent("Transaksi Spaylater belum bisa dimuat.");
    await waitFor(() => expect(rowTexts(kredivoSection)[0]).toContain("cicilan homegym"));
  });

  it("lists opening debt from its bill, and says when a due day is missing", async () => {
    const opening = { ...item("2026-11-01", 400_000), kind: "opening", due_date: "2026-11-20" };
    creditOverviews.kredivo = overview([{ due_date: "2026-11-20", statement_date: "2026-11-01", amount: 400_000, paid: 0, left_to_pay: 400_000, status: "upcoming",
      settled_on: null, items: [opening] }]);
    const nodue = { ...kredivo, id: "akulaku", name: "Akulaku", credit_owed: 90_000, balance: -90_000, payment_day: null, next_due: null };
    accounts = [kredivo, nodue];
    creditOverviews.akulaku = { ...overview([]), due_dates_unavailable: true };
    creditRows.kredivo = [
      { ...purchase("k2", "2026-11-05", "cicilan homegym", 120_000), account_id: "kredivo", account_name: "Kredivo" },
      { ...purchase("k1", "2026-10-28", "beli sepatu", 80_000), account_id: "kredivo", account_name: "Kredivo" },
    ];
    const { hero } = await beranda();
    vi.useRealTimers();
    const user = userEvent.setup();
    await user.click(await within(hero).findByRole("button", { name: /Tagihan kredit/ }));
    const dialog = await screen.findByRole("dialog", { name: "Tagihan kredit" });
    const [kredivoSection, akulaku] = [...dialog.querySelectorAll<HTMLElement>("section.credit-running")];
    await waitFor(() => expect(rowTexts(kredivoSection)).toHaveLength(3));
    expect(rowTexts(kredivoSection)[0]).toContain("beli sepatu");
    expect(rowTexts(kredivoSection)[1]).toContain("Saldo awal");
    expect(rowTexts(kredivoSection)[1]).toContain("utang awal · jatuh tempo 20 Nov");
    expect(rowTexts(kredivoSection)[1]).toContain("−Rp 400.000");
    expect(rowTexts(kredivoSection)[2]).toContain("cicilan homegym");
    expect(within(akulaku).getByText(/Tanggal jatuh tempo belum diisi/)).toBeInTheDocument();
    expect(await within(akulaku).findByText("Belum ada transaksi di rekening ini.")).toBeInTheDocument();
    expect(vi.mocked(api.get)).toHaveBeenCalledWith("/transactions?account_id=akulaku&limit=200");
  });

  it("reads nothing owed", async () => {
    accounts = [{ ...spaylater, balance: 0, credit_owed: 0, next_due: null }];
    const { hero } = await beranda();
    const figure = await within(hero).findByRole("button", { name: /Tagihan kredit/ });
    expect(figure).toHaveTextContent("Rp 0");
    expect(figure).toHaveTextContent("tidak ada tagihan");
  });

  it("hides the owed amount and the bill amount with Sembunyikan saldo", async () => {
    display.hidden = true;
    const { hero } = await beranda();
    const figure = await within(hero).findByRole("button", { name: /Tagihan kredit/ });
    expect(figure).not.toHaveTextContent(/5\.246\.014|400\.000/);
    expect(within(figure).getByRole("img", { name: "Disembunyikan" })).toBeInTheDocument();
    expect(figure).toHaveTextContent("jatuh tempo 20 Nov");
  });
});
