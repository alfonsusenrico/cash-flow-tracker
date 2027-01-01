import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { axe } from "vitest-axe";
import type { AccountItem } from "@/components/accounts/types";
import { api } from "@/lib/api";
import { renderWithIntl } from "@/lib/i18n/testing";
import { DebtPaymentDialog } from "./DebtPaymentDialog";
import type { ObligationItem } from "./types";

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), post: vi.fn() } }));
vi.mock("@/components/layout/AppLayout", () => ({
  useAppCtx: () => ({ hideBalances: false, bal: (amount: number) => `Rp ${amount.toLocaleString("id-ID")}` }),
}));

const debt = { id: "debt-1", name: "Cicilan contoh", total_amount: 500_000, remaining_amount: 300_000, minimum_payment: 100_000 } as ObligationItem;
const cash = { id: "cash-1", name: "Kas contoh", type: "bank", initial_balance: 0, balance: 900_000, is_archived: false, created_at: "2026-09-01" } as AccountItem;

function show() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  const onClose = vi.fn();
  renderWithIntl(
    <QueryClientProvider client={client}>
      <DebtPaymentDialog debt={debt} accounts={[cash]} onClose={onClose} />
    </QueryClientProvider>,
  );
  return { onClose, user: userEvent.setup() };
}

describe("DebtPaymentDialog", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(api.get).mockResolvedValue({ match_state: "none", window_days: 45, candidates: [] });
    vi.mocked(api.post).mockResolvedValue({ ok: true });
  });

  it("repeats the same payment after a lost response", async () => {
    vi.mocked(api.post).mockRejectedValueOnce(new Error("Koneksi terputus"));
    const { user, onClose } = show();
    const save = await screen.findByRole("button", { name: "Catat pembayaran" });
    await user.click(save);
    expect(await screen.findByRole("alert")).toHaveTextContent("Koneksi terputus");
    await user.click(save);
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
    const [first, second] = vi.mocked(api.post).mock.calls.map((call) => call[1]);
    expect(second).toEqual(first);
    expect(first).toMatchObject({ amount: 100_000, obligation_id: "debt-1", idempotency_key: expect.any(String) });
  });

  it("offers the recorded transactions first and records a new one only from its own view", async () => {
    vi.mocked(api.get).mockResolvedValue({ match_state: "single", window_days: 45, candidates: [
      { id: "tx-1", amount: 100_000, date: "2026-10-01T03:00:00+00:00", merchant: "Toko Contoh", notes: null, account_name: "Kas contoh", exact_amount: true },
      { id: "tx-2", amount: 80_000, date: "2026-09-28T03:00:00+00:00", merchant: "Warung Contoh", notes: null, account_name: "Kas contoh", exact_amount: false },
    ] });
    const { user, onClose } = show();
    const dialog = screen.getByRole("dialog");
    expect(await screen.findByRole("button", { name: /^Kaitkan 1 Okt.*Toko Contoh/ })).toBeInTheDocument();
    expect(screen.queryByRole("textbox", { name: "Nominal" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Catat pembayaran" })).not.toBeInTheDocument();
    expect((await axe(dialog)).violations).toHaveLength(0);

    await user.click(screen.getByRole("button", { name: "Catat pembayaran baru" }));
    expect(screen.getByRole("heading", { name: "Catat pembayaran baru" })).toHaveFocus();
    expect(screen.getByText("Hanya untuk pembayaran yang belum tercatat. Ini menambah transaksi baru.")).toBeInTheDocument();
    expect(api.post).not.toHaveBeenCalled();
    await user.clear(screen.getByRole("textbox", { name: "Nominal" }));
    await user.click(screen.getByRole("button", { name: "Catat pembayaran" }));
    const amount = screen.getByRole("textbox", { name: "Nominal" });
    await waitFor(() => expect(amount).toHaveAccessibleDescription("Masukkan nominal yang valid"));
    await waitFor(() => expect(amount).toHaveFocus());
    expect(api.post).not.toHaveBeenCalled();

    await user.click(screen.getByRole("button", { name: "Kembali" }));
    await user.click(screen.getByRole("button", { name: /^Kaitkan 1 Okt/ }));
    await waitFor(() => expect(api.post).toHaveBeenCalledExactlyOnceWith("/obligations/debt-1/payments", { transaction_id: "tx-1" }));
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
  });
});
