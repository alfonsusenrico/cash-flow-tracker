import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "vitest-axe";
import type { Language } from "@/i18n/language";
import { ApiError, api } from "@/lib/api";
import { renderWithIntl } from "@/lib/i18n/testing";
import { TransactionDialog } from "./TransactionDialog";
import type { CreditBlock, CreditSettledItem, LedgerRowDetail } from "./types";

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { patch: vi.fn(), get: vi.fn(), post: vi.fn(), del: vi.fn() },
}));

let hideBalances = false;
vi.mock("@/components/layout/AppLayout", () => ({
  useAppCtx: () => ({ hideBalances, bal: (amount: number) => (hideBalances ? "Rp ••••••" : `Rp ${amount}`) }),
}));

function settled(overrides: Partial<CreditSettledItem>): CreditSettledItem {
  return {
    kind: "purchase", transaction_id: "purchase-1", title: "Kopi Senja", installment: { number: 1, count: 1 },
    amount: 300_000, item_amount: 300_000, due_date: "2026-12-11", ...overrides,
  };
}

function payment(credit: Partial<CreditBlock>): LedgerRowDetail {
  return {
    id: "payment-1", type: "income", amount: 500_000, account_id: "spaylater", account_name: "SPayLater", category_id: null, category_name: "Transfer",
    category_system_key: "internal_movement", name: "Bayar SPayLater", date: "2026-11-07T05:00:00.000Z", movement_id: "movement-1", movement_role: "inbound",
    transfer_target_account_id: "jago", transfer_target_account_name: "Jago", goal_id: null, goal_name: null, obligation_id: null, obligation_name: null,
    receipt_path: null, created_at: "2026-11-07T05:00:00.000Z", review_status: "reviewed",
    credit: { role: "payment", account_id: "spaylater", account_name: "SPayLater", ...credit },
  } as LedgerRowDetail;
}

const purchase = {
  id: "purchase-1", type: "expense", amount: 300_000, account_id: "spaylater", account_name: "SPayLater", category_id: null, category_name: "Makan",
  merchant: "Kopi Senja", name: null, date: "2026-11-05T05:00:00.000Z", goal_id: null, goal_name: null, obligation_id: null, obligation_name: null,
  receipt_path: null, created_at: "2026-11-05T05:00:00.000Z", review_status: "reviewed",
  credit: { role: "purchase", account_id: "spaylater", account_name: "SPayLater", installment_count: 1, settled_on: "2026-11-07", days_to_settle: 2 },
} as LedgerRowDetail;

function serve(row: LedgerRowDetail) {
  vi.mocked(api.get).mockImplementation(async (path) => {
    if (path === "/accounts") return { accounts: [] };
    if (path === `/transactions/${row.id}`) return { transaction: row };
    if (path === "/transactions/purchase-1") return { transaction: purchase };
    throw new Error(`Unexpected GET ${path}`);
  });
}

function dialogFor(id = "payment-1") {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  return <QueryClientProvider client={queryClient}><TransactionDialog transactionId={id} onClose={vi.fn()} record={vi.fn()} /></QueryClientProvider>;
}

async function show(row: LedgerRowDetail, language?: Language) {
  serve(row);
  if (language) renderWithIntl(dialogFor(), { language });
  else render(dialogFor());
  return screen.findByRole("dialog", { name: "Bayar SPayLater" });
}

describe("What a payment paid (show-credit-status-and-payment-settlement)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
  });

  it("lists whole items, a partial share, an instalment, opening debt and the part kept for later", async () => {
    const dialog = await show(payment({
      settled_items: [
        settled({}),
        settled({ transaction_id: "purchase-2", title: "Sepatu lari", installment: { number: 3, count: 6 }, amount: 100_000, item_amount: 100_000 }),
        settled({ transaction_id: "purchase-3", title: "Tas kerja", amount: 70_000, item_amount: 200_000 }),
        settled({ kind: "opening", transaction_id: null, title: null, installment: null, amount: 30_000, item_amount: 30_000 }),
      ],
      kept_for_later: 30_000,
    }));
    const list = within(await within(dialog).findByRole("region", { name: "Dibayar oleh pembayaran ini" }));
    expect(list.getByRole("button", { name: /Kopi Senja.*Jatuh tempo 11 Des.*Rp\s?300\.000/ })).toBeInTheDocument();
    expect(list.getByRole("button", { name: /Sepatu lari.*Cicilan 3\/6.*jatuh tempo 11 Des.*Rp\s?100\.000/ })).toBeInTheDocument();
    expect(list.getByRole("button", { name: /Tas kerja.*Rp\s?70\.000.*dari Rp\s?200\.000/ })).toBeInTheDocument();
    expect(list.getAllByRole("button")).toHaveLength(3);
    expect(list.getByText("Saldo awal")).toBeInTheDocument();
    expect(list.getByText("Disimpan untuk tagihan berikutnya").closest("li")).toHaveTextContent(/Rp\s?30\.000/);
    expect((await axe(dialog)).violations).toHaveLength(0);
  });

  it("speaks English in the English interface", async () => {
    const dialog = await show(payment({
      settled_items: [
        settled({ amount: 100_000 }),
        settled({ kind: "opening", transaction_id: null, title: null, installment: null, amount: 30_000, item_amount: 30_000 }),
      ],
      kept_for_later: 20_000,
    }), "en");
    const list = within(await within(dialog).findByRole("region", { name: "Paid by this payment" }));
    expect(list.getByRole("button", { name: /Kopi Senja.*Due 11 Dec/ })).toHaveTextContent(/of Rp\s?300\.000/);
    expect(list.getByText("Opening balance")).toBeInTheDocument();
    expect(list.getByText("Kept for later")).toBeInTheDocument();
  });

  it("names a fee and a cash advance by their kind when they have no words of their own", async () => {
    const dialog = await show(payment({
      settled_items: [
        settled({ kind: "fee", transaction_id: "fee-1", title: null, installment: null, amount: 5_000, item_amount: 5_000 }),
        settled({ kind: "cash_advance", transaction_id: "advance-1", title: "Pindah saldo", installment: null, amount: 40_000, item_amount: 40_000 }),
        settled({ kind: "cash_advance", transaction_id: "advance-2", title: "Tarik untuk kontrakan", installment: null, amount: 40_000, item_amount: 40_000 }),
        settled({ transaction_id: "purchase-4", title: null, amount: 40_000, item_amount: 40_000 }),
      ],
      kept_for_later: 0,
    }));
    const list = within(await within(dialog).findByRole("region", { name: "Dibayar oleh pembayaran ini" }));
    expect(list.getByRole("button", { name: /^Biaya kredit/ })).toBeInTheDocument();
    expect(list.getByRole("button", { name: /^Tarik tunai/ })).toBeInTheDocument();
    expect(list.getByRole("button", { name: /^Tarik untuk kontrakan/ })).toBeInTheDocument();
    expect(list.getByRole("button", { name: /^Tanpa keterangan/ })).toBeInTheDocument();
  });

  it("opens the purchase from a row and moves focus to its detail", async () => {
    const user = userEvent.setup();
    const dialog = await show(payment({ settled_items: [settled({})], kept_for_later: 0 }));
    await user.click(await within(dialog).findByRole("button", { name: /Kopi Senja/ }));
    expect(await screen.findByRole("dialog", { name: "Kopi Senja" })).toBeInTheDocument();
    await waitFor(() => expect(document.activeElement).toBe(dialog.querySelector(".dlg-b")));
    expect(api.get).toHaveBeenCalledWith("/transactions/purchase-1");
  });

  it.each([["Enter", "{Enter}"], ["Space", " "]])("opens a row with %s", async (_name, key) => {
    const user = userEvent.setup();
    const dialog = await show(payment({ settled_items: [settled({})], kept_for_later: 0 }));
    const row = await within(dialog).findByRole("button", { name: /Kopi Senja/ });
    row.focus();
    expect(row).toHaveFocus();
    await user.keyboard(key);
    expect(await screen.findByRole("dialog", { name: "Kopi Senja" })).toBeInTheDocument();
    await waitFor(() => expect(document.activeElement).toBe(dialog.querySelector(".dlg-b")));
  });

  it("does not carry a focus move over to the next opening when the row is gone", async () => {
    const user = userEvent.setup();
    const row = payment({ settled_items: [settled({})], kept_for_later: 0 });
    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/accounts") return { accounts: [] };
      if (path === "/transactions/payment-1") return { transaction: row };
      throw new ApiError(404, "not found");
    });
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
    const dialogWith = (id: string | null) => (
      <QueryClientProvider client={queryClient}><TransactionDialog transactionId={id} onClose={vi.fn()} record={vi.fn()} /></QueryClientProvider>
    );
    const view = render(dialogWith("payment-1"));
    const dialog = await screen.findByRole("dialog", { name: "Bayar SPayLater" });
    await user.click(await within(dialog).findByRole("button", { name: /Kopi Senja/ }));
    await within(dialog).findByRole("alert");
    view.rerender(dialogWith(null));
    await waitFor(() => expect(screen.queryByRole("dialog")).not.toBeInTheDocument());
    view.rerender(dialogWith("payment-1"));
    const reopened = await screen.findByRole("dialog", { name: "Bayar SPayLater" });
    await within(reopened).findByRole("button", { name: /Kopi Senja/ });
    expect(document.activeElement).not.toBe(reopened.querySelector(".dlg-b"));
  });

  it("hides every amount with Sembunyikan saldo", async () => {
    hideBalances = true;
    const dialog = await show(payment({ settled_items: [settled({ amount: 100_000 })], kept_for_later: 25_000 }));
    const region = await within(dialog).findByRole("region", { name: "Dibayar oleh pembayaran ini" });
    expect(region).not.toHaveTextContent(/\d{2,3}[.,]\d{3}/);
    expect(within(region).getAllByRole("img", { name: "Disembunyikan" })).toHaveLength(3);
  });

  it("shows nothing extra when the account has no payment day", async () => {
    const dialog = await show(payment({ settled_items: [], kept_for_later: 0, due_dates_unavailable: true }));
    expect(within(dialog).queryByRole("region", { name: "Dibayar oleh pembayaran ini" })).not.toBeInTheDocument();
  });

  it("shows a payment that covered nothing yet as kept for later only", async () => {
    const dialog = await show(payment({ settled_items: [], kept_for_later: 500_000 }));
    const region = await within(dialog).findByRole("region", { name: "Dibayar oleh pembayaran ini" });
    expect(within(region).queryAllByRole("button")).toHaveLength(0);
    expect(region).toHaveTextContent(/Rp\s?500\.000/);
  });
});

describe("Diganti and Mengganti (link-reimbursements-to-expenses)", () => {
  const expense = {
    id: "coffee", type: "expense", amount: 25_500, account_id: "jago", account_name: "Jago", category_id: "belanja", category_name: "Belanja",
    name: "beli kopi titipan mama", merchant: null, date: "2026-10-28T11:34:00.000Z", goal_id: null, goal_name: null, obligation_id: null,
    obligation_name: null, receipt_path: null, created_at: "2026-10-28T11:34:00.000Z", review_status: "reviewed",
    reimbursement: { repays: [], unallocated: null, repaid_total: 25_500,
      repaid_by: [{ transaction_id: "mama", amount: 25_500, date: "2026-10-28T23:35:00.000Z", name: "Dari ibu", merchant: null }] },
  } as LedgerRowDetail;
  const money = {
    id: "mama", type: "income", amount: 100_000, account_id: "jago", account_name: "Jago", category_id: "patungan", category_name: "Patungan & Ganti Uang",
    name: "Dari ibu", merchant: null, date: "2026-10-28T23:35:00.000Z", goal_id: null, goal_name: null, obligation_id: null, obligation_name: null,
    receipt_path: null, created_at: "2026-10-28T23:35:00.000Z", review_status: "reviewed",
    reimbursement: { repays: [{ transaction_id: "coffee", amount: 25_500, expense_amount: 25_500, date: "2026-10-28T11:34:00.000Z",
      name: "beli kopi titipan mama", merchant: null }], unallocated: 74_500, repaid_by: [], repaid_total: 0 },
  } as LedgerRowDetail;

  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/accounts") return { accounts: [] };
      if (path === "/transactions/coffee") return { transaction: expense };
      if (path === "/transactions/mama") return { transaction: money };
      throw new Error(`Unexpected GET ${path}`);
    });
  });

  function open(id: string) {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
    render(<QueryClientProvider client={queryClient}><TransactionDialog transactionId={id} onClose={vi.fn()} record={vi.fn()} /></QueryClientProvider>);
  }

  it("shows on the expense what repaid it, and opens that row", async () => {
    const user = userEvent.setup();
    open("coffee");
    const dialog = await screen.findByRole("dialog", { name: "beli kopi titipan mama" });
    const section = within(dialog).getByRole("region", { name: "Diganti Rp 25.500" });
    expect(section).toHaveTextContent("Dari ibu");
    expect((await axe(dialog)).violations).toHaveLength(0);
    await user.click(within(section).getByRole("button", { name: /Dari ibu/ }));
    expect(await screen.findByRole("dialog", { name: "Dari ibu" })).toBeInTheDocument();
  });

  it("shows on the reimbursement what it repays and the rest not counted", async () => {
    open("mama");
    const dialog = await screen.findByRole("dialog", { name: "Dari ibu" });
    const section = within(dialog).getByRole("region", { name: "Mengganti" });
    expect(section).toHaveTextContent("beli kopi titipan mama");
    expect(section).toHaveTextContent("Sisa, tidak dihitungRp 74.500");
  });
});

describe("Money set aside for a credit purchase (ask-purchase-behind-set-aside)", () => {
  const common = {
    merchant: null, goal_id: null, goal_name: null, obligation_id: null, obligation_name: null, receipt_path: null,
    date: "2026-09-28T10:15:00.000Z", created_at: "2026-09-28T10:15:00.000Z", review_status: "reviewed",
  };
  const bought = {
    ...common, id: "coffee", type: "expense", amount: 48_000, account_id: "credit", account_name: "Paylater Contoh", category_id: "jajan",
    category_name: "Jajan", name: "Kopi Contoh",
    set_aside: { role: "purchase", move: { id: "move", amount: 75_000, date: "2026-09-28T10:15:00.000Z", source_name: "Kantong Utama", pocket_name: "Tagihan Contoh" } },
  } as LedgerRowDetail;
  const move = {
    ...common, id: "move", type: "expense", amount: 75_000, account_id: "main", account_name: "Kantong Utama", category_id: "internal",
    category_name: "Internal Movement", name: "Pindah saldo ke Tagihan Contoh", movement_id: "m1", movement_role: "outbound",
    transfer_target_account_id: "bills", transfer_target_account_name: "Tagihan Contoh", waiting: true,
    set_aside: { role: "move", credit_account_name: "Paylater Contoh", asks: true, not_purchase: false, remaining: 27_000,
      purchases: [{ id: "coffee", name: "Kopi Contoh", amount: 48_000, date: "2026-09-28T09:00:00.000Z" }] },
  } as LedgerRowDetail;

  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
    serveRows(bought, move);
  });

  function serveRows(...rows: LedgerRowDetail[]) {
    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/accounts") return { accounts: [] };
      const row = rows.find((item) => path === `/transactions/${item.id}`);
      if (row) return { transaction: row };
      throw new Error(`Unexpected GET ${path}`);
    });
  }

  it("lists on the move what was bought and what is still unknown", async () => {
    const user = userEvent.setup();
    render(dialogFor("move"));
    const section = await screen.findByRole("region", { name: "Untuk belanja di Paylater Contoh" });
    expect(section).toHaveTextContent("Kopi Contoh");
    expect(section).toHaveTextContent("Belum diketahuiRp 27.000");
    expect((await axe(screen.getByRole("dialog"))).violations).toHaveLength(0);
    await user.click(within(section).getByRole("button", { name: /Kopi Contoh/ }));
    expect(await screen.findByRole("dialog", { name: "Kopi Contoh" })).toBeInTheDocument();
  });

  it("separates a wrong match from the purchase", async () => {
    vi.mocked(api.del).mockImplementation(async () => {
      serveRows({ ...bought, set_aside: null } as LedgerRowDetail);
      return { ok: true };
    });
    const user = userEvent.setup();
    render(dialogFor("coffee"));
    const section = await screen.findByRole("region", { name: "Uangnya sudah disisihkan" });
    expect(section).toHaveTextContent("Pindah saldo ke Tagihan Contoh");
    await user.click(within(section).getByRole("button", { name: "Bukan untuk belanja ini" }));
    expect(api.del).toHaveBeenCalledWith("/transactions/coffee/set-aside");
    await waitFor(() => expect(screen.queryByRole("region", { name: "Uangnya sudah disisihkan" })).not.toBeInTheDocument());
  });

  it("says when a separation failed and keeps the link", async () => {
    vi.mocked(api.del).mockRejectedValue(new Error("Tidak ada jaringan."));
    const user = userEvent.setup();
    render(dialogFor("coffee"));
    await user.click(await screen.findByRole("button", { name: "Bukan untuk belanja ini" }));
    expect(await screen.findByRole("alert")).toHaveTextContent("Tidak ada jaringan.");
    expect(screen.getByRole("region", { name: "Uangnya sudah disisihkan" })).toBeInTheDocument();
  });

  it("shows a move that was no purchase, and nothing while only the question is open", async () => {
    serveRows({ ...move, waiting: false, set_aside: { ...move.set_aside, asks: false, not_purchase: true, remaining: 0, purchases: [] } } as LedgerRowDetail);
    const { unmount } = render(dialogFor("move"));
    expect(await screen.findByRole("region", { name: "Untuk belanja di Paylater Contoh" })).toHaveTextContent("Bukan belanja");
    unmount();
    serveRows({ ...move, set_aside: { ...move.set_aside, remaining: 75_000, purchases: [] } } as LedgerRowDetail);
    render(dialogFor("move"));
    expect(await screen.findByRole("link", { name: "Jawab di Tinjau" })).toBeInTheDocument();
    expect(screen.queryByRole("region", { name: "Untuk belanja di Paylater Contoh" })).not.toBeInTheDocument();
  });
});

describe("Tags in the transaction detail (transaction-tags)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
  });

  async function showPurchase(tags: { id: string; name: string }[]) {
    serve({ ...purchase, id: "tagged-1", tags } as LedgerRowDetail);
    render(dialogFor("tagged-1"));
    return screen.findByRole("dialog", { name: "Kopi Senja" });
  }

  it("lists each tag as a link to the ledger filtered by it", async () => {
    const dialog = await showPurchase([
      { id: "aaaaaaaa-1111-4111-8111-111111111111", name: "fellowship coach" },
      { id: "bbbbbbbb-2222-4222-8222-222222222222", name: "Malang trip" },
    ]);
    const fact = within(dialog).getByText("Tag").nextElementSibling as HTMLElement;
    expect(fact).toHaveTextContent("fellowship coach, Malang trip");
    expect(within(fact).getByRole("link", { name: "fellowship coach" })).toHaveAttribute("href", "/ledger?tag=aaaaaaaa-1111-4111-8111-111111111111");
    expect(within(fact).getByRole("link", { name: "Malang trip" })).toHaveAttribute("href", "/ledger?tag=bbbbbbbb-2222-4222-8222-222222222222");
    expect((await axe(dialog)).violations).toHaveLength(0);
  });

  it("says none, like the other facts, for a row without tags", async () => {
    const dialog = await showPurchase([]);
    const fact = within(dialog).getByText("Tag").nextElementSibling as HTMLElement;
    expect(fact).toHaveTextContent("—");
    expect(within(fact).queryByRole("link")).not.toBeInTheDocument();
  });
});

describe("Balance adjustment in the transaction detail (fix-balance-adjustment-ledger-kind)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
  });

  it("shows single-account adjustment facts without partner warnings and opens the edit dialog", async () => {
    const user = userEvent.setup();
    const adjustment = {
      id: "adj-1",
      type: "income",
      amount: 16,
      account_id: "acc-1",
      account_name: "Main Pocket",
      account_parent_name: "Jago",
      category_id: "cat-adj",
      category_name: "Penyesuaian Saldo",
      category_system_key: "balance_adjustment",
      is_excluded_from_budget: true,
      name: "Bunga bulanan",
      date: "2026-11-30T00:42:00+07:00",
      movement_id: null,
      goal_id: null,
      goal_name: null,
      obligation_id: null,
      obligation_name: null,
      receipt_path: null,
      created_at: "2026-11-30T00:42:00+07:00",
      review_status: "reviewed",
      source: "reconcile",
      classified_by: "system",
    } as LedgerRowDetail;

    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/accounts") return { accounts: [{ id: "acc-1", name: "Main Pocket", type: "bank", balance: 1000 }] };
      if (path === "/categories") return { categories: [{ id: "cat-adj", name: "Penyesuaian Saldo", system_key: "balance_adjustment", type: "income" }] };
      if (path === "/goals") return { goals: [] };
      if (path === "/obligations") return { obligations: [] };
      if (path === "/transactions/adj-1") return { transaction: adjustment };
      throw new Error(`Unexpected GET ${path}`);
    });

    render(dialogFor("adj-1"));
    const dialog = await screen.findByRole("dialog", { name: "Bunga bulanan" });
    expect(within(dialog).getByText("Jenis").nextElementSibling).toHaveTextContent("Penyesuaian saldo");
    expect(within(dialog).getByText("Rekening").nextElementSibling).toHaveTextContent("Jago · Main Pocket");
    expect(within(dialog).getByText("Kategori").nextElementSibling).toHaveTextContent("Penyesuaian Saldo");
    expect(within(dialog).queryByText("Pasangan belum ditemukan")).not.toBeInTheDocument();
    expect(within(dialog).queryByText("Status pasangan")).not.toBeInTheDocument();
    expect((await axe(dialog)).violations).toHaveLength(0);

    await user.click(within(dialog).getByRole("button", { name: "Ubah" }));
    expect(await screen.findByRole("dialog", { name: "Ubah transaksi" })).toBeInTheDocument();
  });
});

describe("A move without its other side in the transaction detail", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
  });

  it("opens the edit dialog, and an ordinary category makes it income", async () => {
    const user = userEvent.setup();
    const categories = [
      { id: "cat-move", name: "Pindah saldo", kind: "income", system_key: "internal_movement" },
      { id: "cat-pay", name: "Hadiah", kind: "income", system_key: null },
    ];
    const received = {
      id: "move-1", type: "income", amount: 25_000, account_id: "acc-1", account_name: "Dompet", account_parent_name: null,
      category_id: "cat-move", category_name: "Pindah saldo", category_system_key: "internal_movement", is_excluded_from_budget: true,
      name: "Uang contoh", date: "2026-11-30T06:35:00+07:00", movement_id: null, goal_id: null, goal_name: null, obligation_id: null,
      obligation_name: null, receipt_path: null, created_at: "2026-11-30T06:35:00+07:00", review_status: "reviewed", source: "manual", classified_by: "user",
    } as LedgerRowDetail;
    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/accounts") return { accounts: [{ id: "acc-1", name: "Dompet", type: "cash", balance: 100_000 }] };
      if (path === "/categories") return { categories };
      if (path === "/goals") return { goals: [] };
      if (path === "/obligations") return { obligations: [] };
      if (path === "/transactions/move-1") return { transaction: received };
      throw new Error(`Unexpected GET ${path}`);
    });
    vi.mocked(api.patch).mockResolvedValue({ ok: true });

    render(dialogFor("move-1"));
    await user.click(await screen.findByRole("button", { name: "Ubah" }));

    const edit = await screen.findByRole("dialog", { name: "Ubah transaksi" });
    const category = within(edit).getByRole("combobox", { name: "Kategori" });
    await waitFor(() => expect(category).toHaveValue("cat-move"));
    await user.selectOptions(category, "cat-pay");
    await user.click(within(edit).getByRole("button", { name: "Simpan" }));
    await waitFor(() => expect(api.patch).toHaveBeenCalledWith("/transactions/move-1", expect.objectContaining({ type: "income", category_id: "cat-pay" })));
  });
});

describe("Where arriving money came from (learn-arrival-sources)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    hideBalances = false;
  });

  it.each([["id", "Asal uang", "Dari kebiasaan · 2 dari 2 pilihan sebelumnya"], ["en", "Money from", "From a habit · 2 of 2 earlier choices"]] as const)(
    "names the earlier choices an automatic move followed (%s)", async (language, label, basis) => {
      const dialog = await show({ ...payment({}), arrival_basis: { agreeing: 2, support: 2 } }, language);
      expect(within(dialog).getByText(label).nextElementSibling).toHaveTextContent(basis);
    },
  );

  it("says nothing on a move the owner completed", async () => {
    const dialog = await show({ ...payment({}), arrival_basis: null });
    expect(dialog).not.toHaveTextContent("Asal uang");
  });
});

describe("Why a salary was recorded by itself (record-known-salary)", () => {
  it.each([["id", "Kebiasaan", "Sama seperti 3 gaji sebelumnya"], ["en", "Habit", "Same as 3 earlier salaries"]] as const)("names the confirmed salaries it fits (%s)", async (language, label, basis) => {
    const salary = { ...purchase, id: "payment-1", type: "income", name: "Bayar SPayLater", merchant: null, classified_by: "habit", habit_basis: null, salary_basis: { receipts: 3 } } as LedgerRowDetail;
    const dialog = await show(salary, language);
    expect(within(dialog).getByText(label, { selector: "dt" }).nextElementSibling).toHaveTextContent(basis);
  });
});
