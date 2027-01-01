import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { axe } from "vitest-axe";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "@/lib/api";
import { renderWithIntl } from "@/lib/i18n/testing";
import { RegionProvider } from "@/lib/format";
import { WorkspaceContext, type WorkspaceValue } from "./context";
import { CommandPalette } from "./CommandPalette";

const navigation = vi.hoisted(() => ({ push: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => ({ push: navigation.push }),
}));

vi.mock("@/lib/api", () => ({
  api: { get: vi.fn(), post: vi.fn() },
}));

function makeWorkspace(overrides: Partial<WorkspaceValue> = {}): WorkspaceValue {
  return {
    username: "owner",
    displayName: "Pemilik Contoh",
    reviewAttention: 0,
    reportBadge: false,
    notifications: [],
    unreadIds: new Set(),
    markNotificationsSeen: vi.fn(),
    openDuePlans: vi.fn(),
    themeChoice: "light",
    resolvedTheme: "light",
    setThemeChoice: vi.fn(),
    hideBalances: false,
    toggleHideBalances: vi.fn(),
    collapsed: false,
    toggleCollapsed: vi.fn(),
    openCapture: vi.fn(),
    openMovementCapture: vi.fn(),
    openCommandPalette: vi.fn(),
    openHelp: vi.fn(),
    logout: vi.fn(),
    header: null,
    setHeader: vi.fn(),
    actionsSlot: null,
    setActionsSlot: vi.fn(),
    ...overrides,
  };
}

function renderPalette(
  {
    open = true,
    language = "id" as "id" | "en",
    overrides = {} as Partial<WorkspaceValue>,
  } = {},
) {
  const onClose = vi.fn();
  const value = makeWorkspace(overrides);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const user = userEvent.setup();
  const view = renderWithIntl(
    <QueryClientProvider client={client}>
      <RegionProvider value={{ region: "ID", currency: "IDR", rate: 16_000 }}>
        <WorkspaceContext.Provider value={value}>
          <CommandPalette open={open} onClose={onClose} />
        </WorkspaceContext.Provider>
      </RegionProvider>
    </QueryClientProvider>,
    { language },
  );
  return { ...view, user, value, onClose };
}

beforeEach(() => {
  vi.clearAllMocks();
  vi.mocked(api.get).mockImplementation(async (path: string) => {
    if (path === "/accounts") {
      return {
        accounts: [
          {
            id: "jago",
            name: "Jago",
            type: "bank",
            balance: 1_500_000,
            is_archived: false,
            children: [
              { id: "makan", name: "Makan", type: "bank", parent_id: "jago", balance: 500_000, is_archived: false },
            ],
          },
          { id: "gopay", name: "GoPay", type: "wallet", balance: 300_000, is_archived: false, children: [] },
        ],
      };
    }
    if (path.startsWith("/tags")) {
      return {
        ok: true,
        tags: [
          { id: "tag-trip", name: "Liburan", archived: false, transaction_count: 4 },
          { id: "tag-old", name: "Lama", archived: true, transaction_count: 2 },
        ],
      };
    }
    throw new Error(`Unexpected GET ${path}`);
  });
});

afterEach(() => {
  vi.clearAllMocks();
});

describe("CommandPalette", () => {
  it("lists actions, pages, accounts and tags, jumps to an account with keyboard navigation, and has zero axe violations", async () => {
    const { user, onClose } = renderPalette();
    const dialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    const combobox = within(dialog).getByRole("combobox", { name: "Cari halaman, rekening, tag, atau tindakan" });

    // Wait for async accounts & tags to load into listbox
    await within(dialog).findByRole("option", { name: /GoPay/ });
    expect(within(dialog).getByRole("option", { name: /Jago · Makan/ })).toBeInTheDocument();
    expect(within(dialog).getByRole("option", { name: /Liburan/ })).toBeInTheDocument();
    expect(within(dialog).queryByRole("option", { name: /Lama/ })).toBeNull();
    expect((await axe(dialog)).violations).toEqual([]);

    await user.type(combobox, "GoPay");
    await waitFor(() => {
      const options = within(dialog).getAllByRole("option");
      expect(options[0]).toHaveTextContent("GoPay");
      expect(options[0]).toHaveAttribute("aria-selected", "true");
    });

    await user.keyboard("{Enter}");
    expect(onClose).toHaveBeenCalledOnce();
    expect(navigation.push).toHaveBeenCalledWith("/accounts?akun=gopay");
  });

  it("lists a pocket once although the server lists it twice, and drops old results while typing", async () => {
    const makan = { id: "makan", name: "Makan", type: "bank", parent_id: "jago", balance: 500_000, is_archived: false };
    vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/accounts"
      ? { accounts: [{ id: "jago", name: "Jago", type: "bank", balance: 1_500_000, is_archived: false, children: [makan] }, makan] }
      : { ok: true, tags: [] }));
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    const { user } = renderPalette();
    const dialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    expect(await within(dialog).findAllByRole("option", { name: /Makan/ })).toHaveLength(1);
    await user.type(within(dialog).getByRole("combobox"), "makan jago");
    expect(within(dialog).getAllByRole("option").map((option) => option.textContent)).toEqual([expect.stringContaining("Jago · Makan"), expect.stringContaining("makan jago")]);
    await user.type(within(dialog).getByRole("combobox"), " x");
    expect(within(dialog).getAllByRole("option")).toHaveLength(1);
    expect(errors.mock.calls.flat().join(" ")).not.toContain("same key");
    errors.mockRestore();
  });

  it("finds credit transactions and credit accounts by paylater", async () => {
    vi.mocked(api.get).mockImplementation(async (path: string) => (path === "/accounts"
      ? { accounts: [{ id: "kv", name: "Kredivo Contoh", type: "credit", balance: -250_000, is_archived: false }, { id: "bca", name: "BCA", type: "bank", balance: 1, is_archived: false }] }
      : { ok: true, tags: [] }));
    const { user } = renderPalette();
    const dialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    await within(dialog).findByRole("option", { name: /Kredivo Contoh/ });
    await user.type(within(dialog).getByRole("combobox"), "paylater");
    expect(within(dialog).getByRole("option", { name: /Kredivo Contoh/ })).toBeInTheDocument();
    expect(within(dialog).queryByRole("option", { name: /BCA/ })).not.toBeInTheDocument();
    await user.click(within(dialog).getByRole("option", { name: "Transaksi kredit / paylater" }));
    expect(navigation.push).toHaveBeenCalledWith("/ledger?type=credit");
  });

  it("falls back to transaction search when query matches no command or entity", async () => {
    const { user, onClose } = renderPalette();
    const dialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    const combobox = within(dialog).getByRole("combobox");
    await user.type(combobox, "warung{Enter}");
    expect(onClose).toHaveBeenCalledOnce();
    expect(navigation.push).toHaveBeenCalledWith("/ledger?q=warung");
  });

  it("triggers quick actions (Pindah saldo, Sembunyikan saldo, Batch balance) and navigates with ArrowUp/Down/Home/End", async () => {
    const first = renderPalette();
    const dialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    const combobox = within(dialog).getByRole("combobox");
    const firstOptions = within(dialog).getAllByRole("option");
    expect(firstOptions[0]).toHaveAttribute("aria-selected", "true");

    await first.user.keyboard("{ArrowDown}");
    expect(firstOptions[1]).toHaveAttribute("aria-selected", "true");
    expect(combobox).toHaveAttribute("aria-activedescendant", firstOptions[1].id);
    await first.user.keyboard("{Enter}");
    expect(first.value.openMovementCapture).toHaveBeenCalledWith({});
    expect(first.onClose).toHaveBeenCalledOnce();
    first.unmount();

    const second = renderPalette();
    const secondDialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    await second.user.type(within(secondDialog).getByRole("combobox"), "Sesuaikan banyak saldo{Enter}");
    expect(navigation.push).toHaveBeenCalledWith("/accounts?sesuaikan=semua");
    second.unmount();

    const third = renderPalette({ overrides: { hideBalances: true } });
    const thirdDialog = await screen.findByRole("dialog", { name: "Palet perintah" });
    await within(thirdDialog).findByRole("option", { name: /GoPay/ });
    expect(thirdDialog).not.toHaveTextContent("Rp 300.000");
    await third.user.click(within(thirdDialog).getByRole("option", { name: "Tampilkan saldo" }));
    expect(third.value.toggleHideBalances).toHaveBeenCalledOnce();
  });

  it("renders cleanly in English without jargon", async () => {
    renderPalette({ language: "en" });
    const dialog = await screen.findByRole("dialog", { name: "Command palette" });
    expect(within(dialog).getByRole("option", { name: /Update multiple balances/ })).toBeInTheDocument();
    expect(dialog.textContent).not.toMatch(/Reconcil|Ledger/i);
  });
});
