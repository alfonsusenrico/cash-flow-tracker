import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";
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
    const save = screen.getByRole("button", { name: "Catat pembayaran manual" });
    await user.click(save);
    expect(await screen.findByRole("alert")).toHaveTextContent("Koneksi terputus");
    await user.click(save);
    await waitFor(() => expect(onClose).toHaveBeenCalledOnce());
    const [first, second] = vi.mocked(api.post).mock.calls.map((call) => call[1]);
    expect(second).toEqual(first);
    expect(first).toMatchObject({ amount: 100_000, obligation_id: "debt-1", idempotency_key: expect.any(String) });
  });
});
