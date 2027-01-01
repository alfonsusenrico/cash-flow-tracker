import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { axe } from "vitest-axe";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { api } from "@/lib/api";
import { renderWithIntl } from "@/lib/i18n/testing";
import { CategoriesSection } from "./CategoriesSection";

vi.mock("@/lib/api", () => ({ api: { get: vi.fn(), post: vi.fn(), patch: vi.fn(), del: vi.fn() } }));
vi.mock("@/components/workspace/money", () => ({ useMoney: () => (amount: number) => `Rp ${amount.toLocaleString("id-ID")}` }));

const CATEGORIES = [
  { id: "belanja", name: "Belanja Contoh", kind: "expense", kakeibo_type: "need", monthly_budget: 500_000, is_archived: false },
  { id: "gaji", name: "Gaji Contoh", kind: "income", kakeibo_type: null, is_archived: false },
  { id: "lama", name: "Lama Contoh", kind: "expense", kakeibo_type: "want", is_archived: true },
];

function renderSection() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  return renderWithIntl(<QueryClientProvider client={queryClient}><CategoriesSection /></QueryClientProvider>, { language: "id" });
}

describe("Kategori in Pengaturan (simplify-menus D4)", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    vi.mocked(api.get).mockResolvedValue({ categories: CATEGORIES });
    vi.mocked(api.patch).mockResolvedValue({ ok: true });
  });

  it("lists the categories by pillar with income and archived ones on the page, without a dialog", async () => {
    const { container } = renderSection();
    expect(await screen.findByRole("heading", { name: "Kebutuhan" })).toBeInTheDocument();
    expect(screen.getByText("anggaran Rp 500.000")).toBeInTheDocument();
    expect(screen.getByRole("heading", { name: "Pemasukan" })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Pulihkan kategori Lama Contoh" })).toBeInTheDocument();
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect((await axe(container)).violations).toHaveLength(0);
  });

  it("changes a category in place, returns to the list and gives focus back to its button", async () => {
    const user = userEvent.setup();
    renderSection();
    await user.click(await screen.findByRole("button", { name: "Ubah Belanja Contoh" }));
    const name = screen.getByRole("textbox", { name: "Nama" });
    await user.clear(name);
    await user.type(name, "Belanja Baru");
    await user.click(screen.getByRole("button", { name: "Simpan" }));
    await waitFor(() => expect(api.patch).toHaveBeenCalledWith("/categories/belanja", expect.objectContaining({ name: "Belanja Baru" })));
    await waitFor(() => expect(screen.getByRole("button", { name: "Ubah Belanja Contoh" })).toHaveFocus());
  });

  it("keeps the form with its message when saving fails", async () => {
    vi.mocked(api.patch).mockRejectedValue(new Error("Nama sudah dipakai"));
    const user = userEvent.setup();
    renderSection();
    await user.click(await screen.findByRole("button", { name: "Ubah Belanja Contoh" }));
    await user.click(screen.getByRole("button", { name: "Simpan" }));
    expect(await screen.findByText("Nama sudah dipakai")).toBeInTheDocument();
    expect(screen.getByRole("textbox", { name: "Nama" })).toHaveValue("Belanja Contoh");
  });
});
