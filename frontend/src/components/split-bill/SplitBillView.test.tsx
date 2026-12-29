import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { axe } from "vitest-axe";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { ToastProvider } from "@/components/workspace/overlays";
import { api, ApiError } from "@/lib/api";
import type { SplitBill } from "@/lib/splitBills";
import { createSplitBillServer } from "@/test/splitBillServer";
import { SplitBillView } from "./SplitBillView";

const address = vi.hoisted(() => ({ search: "", listeners: new Set<() => void>() }));
vi.mock("next/navigation", async () => {
  const { useSyncExternalStore } = await import("react");
  return {
    usePathname: () => "/split-bill",
    useSearchParams: () => new URLSearchParams(useSyncExternalStore(
      (listener) => { address.listeners.add(listener); return () => address.listeners.delete(listener); },
      () => address.search,
    )),
  };
});
vi.mock("@/lib/urlState", () => ({
  pushSearch: (href: string) => {
    address.search = href.split("?")[1] ?? "";
    address.listeners.forEach((listener) => listener());
  },
}));

let server: ReturnType<typeof createSplitBillServer>;
const dinner = (change: Partial<SplitBill> = {}) => server.addBill({
  title: "Warung Senja", lines: [{ name: "Rawon", quantity: 1, amount: 60_000, shares: [] }],
  members: ["me", "beni", "ayu"].map((id) => server.member(server.state.people.find((person) => person.id === id)!)), ...change,
});
const stored = (id: string) => server.state.bills.get(id)!;
const saves = () => server.state.requests.filter((request) => request.method === "PUT" && request.path.startsWith("/split-bills/"));

function show(bill?: string) {
  address.search = bill ? `bill=${bill}` : "";
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } });
  const view = render(<QueryClientProvider client={client}><ToastProvider><SplitBillView /></ToastProvider></QueryClientProvider>);
  return { ...view, user: userEvent.setup() };
}
const button = (name: string | RegExp) => screen.findByRole("button", { name });
const inDialog = (name: string) => within(screen.getByRole("dialog")).getByRole("button", { name });
const sharing = (item: string) => within(screen.getByRole("group", { name: `${item} untuk` }));

beforeEach(() => {
  const kept = new Map<string, string>();
  vi.stubGlobal("localStorage", { getItem: (key: string) => kept.get(key) ?? null, setItem: (key: string, value: string) => kept.set(key, value) });
  server = createSplitBillServer();
  vi.spyOn(api, "get").mockImplementation((path) => server.respond("GET", path) as never);
  vi.spyOn(api, "post").mockImplementation((path, body) => server.respond("POST", path, body) as never);
  vi.spyOn(api, "put").mockImplementation((path, body) => server.respond("PUT", path, body) as never);
  vi.spyOn(api, "del").mockImplementation((path) => server.respond("DELETE", path) as never);
  vi.spyOn(api, "upload").mockImplementation((path) => server.respond("POST", path) as never);
});

describe("the list", () => {
  it("says what to do when empty and shows each bill's state", async () => {
    const { container, unmount } = show();
    expect(await screen.findByText("Belum ada tagihan")).toBeInTheDocument();
    expect((await axe(container)).violations).toEqual([]);
    unmount();
    dinner();
    server.addBill({ title: "Kopi" });
    show();
    expect(await screen.findByText(/0 dari 2 lunas/)).toBeInTheDocument();
    expect(screen.getByText(/Belum lengkap/)).toBeInTheDocument();
  });

  it("offers another try when loading fails", async () => {
    server.state.fail = { method: "GET", path: /^\/split-bills$/, error: new TypeError("offline") };
    const { user } = show();
    await user.click(await button("Coba lagi"));
    expect(await screen.findByText("Belum ada tagihan")).toBeInTheDocument();
  });

  it("edits a person's number and accounts, and deletes one after asking", async () => {
    const { user } = show();
    await user.click(await button("Tindakan lain"));
    await user.click(screen.getByRole("menuitem", { name: "Kelola orang" }));
    await user.click(await screen.findByRole("button", { name: /^Ayu/ }));
    const phone = screen.getByRole("textbox", { name: "Nomor WhatsApp" });
    await user.type(phone, "0812-0000-0002");
    await user.type(screen.getByRole("combobox", { name: "Bank atau e-wallet" }), "OVO");
    await user.click(inDialog("Simpan"));
    expect(await screen.findByText("Isi nama bank dan nomornya.")).toBeInTheDocument();
    await user.type(screen.getByRole("textbox", { name: "Nomor" }), "081200000002");
    await user.click(inDialog("Simpan"));
    await waitFor(() => expect(server.state.people[2]).toMatchObject({ phone: "0812-0000-0002", payments: [{ provider: "OVO", number: "081200000002" }] }));
    await user.click(await screen.findByRole("button", { name: /^Ayu/ }));
    await user.click(inDialog("Hapus"));
    expect(server.state.people).toHaveLength(3);
    await user.click(inDialog("Hapus"));
    await waitFor(() => expect(server.state.people).toHaveLength(2));
  });
});

describe("from a photo", () => {
  const photo = () => new File(["x"], "bill.png", { type: "image/png" });

  it("uploads, reads and is ready to send without another button", async () => {
    server.state.recent = ["beni", "ayu"];
    const { container, user } = show();
    await screen.findByText("Belum ada tagihan");
    let release = () => {};
    server.state.hold = { path: /\/read$/, until: new Promise((resolve) => { release = resolve; }) };
    await user.upload(container.querySelector<HTMLInputElement>("input[type=file]")!, [photo(), photo()]);
    expect(await screen.findByText(/Membaca tagihan/)).toBeInTheDocument();
    // People picked during the reading are kept.
    await user.click(await button("Grup terakhir: Beni, Ayu"));
    release();
    expect(await button("Ubah Nasi Goreng, Rp 60.000")).toBeInTheDocument();
    expect(await screen.findByRole("link", { name: "Kirim lewat WhatsApp" })).toHaveAttribute("href", "https://wa.me/?text=Grup");
    expect(stored("bill-1")).toMatchObject({ title: "Kedai Awan", photos: [{ id: "photo-1" }, { id: "photo-2" }] });
    expect(stored("bill-1").members.map((member) => member.name)).toEqual(["Raka", "Beni", "Ayu"]);
  });

  it("keeps the photo and says why when it cannot be read", async () => {
    server.state.fail = { method: "POST", path: /\/read$/, error: new ApiError(422, { code: "split_bill_unreadable", message: "Fotonya belum terbaca." }) };
    const { container, user } = show();
    await screen.findByText("Belum ada tagihan");
    await user.upload(container.querySelector<HTMLInputElement>("input[type=file]")!, photo());
    expect(await screen.findByRole("alert")).toHaveTextContent("Fotonya belum terbaca.");
    expect(screen.getByRole("button", { name: "Lihat foto 1" })).toBeInTheDocument();
    await user.click(await button("Baca ulang foto"));
    expect(await button("Ubah Nasi Goreng, Rp 60.000")).toBeInTheDocument();
  });

  it("asks before a new photo replaces the items", async () => {
    const bill = dinner({ photos: [{ id: "photo-1" }] });
    const { user } = show(bill.id);
    await user.click(await button("Baca ulang foto"));
    expect(screen.getByRole("alert")).toBeInTheDocument();
    expect(server.state.requests.some((request) => request.path.endsWith("/read"))).toBe(false);
    await user.click(within(screen.getByRole("alert")).getAllByRole("button")[1]);
    expect(stored(bill.id).lines[0].name).toBe("Rawon");
  });
});

describe("a bill", () => {
  it("is typed with name, price and Enter, and stays ready for the next item", async () => {
    const { user } = show();
    await user.click(await button("Ketik sendiri"));
    const name = await screen.findByRole("textbox", { name: "Cari atau tambah nama" });
    await user.type(name, "beni{Enter}");
    await user.type(name, "Citra{Enter}");
    const item = screen.getByRole("textbox", { name: "Nama item" });
    await user.type(item, "Rawon");
    await user.type(screen.getByRole("textbox", { name: "Harga" }), "42000{Enter}");
    expect(item).toHaveFocus();
    await waitFor(() => expect(stored("bill-1").lines).toHaveLength(1));
    expect(stored("bill-1").lines[0]).toEqual({ name: "Rawon", quantity: 1, amount: 42_000, shares: [] });
  });

  it("adds saved people without a duplicate and new ones by name", async () => {
    const bill = server.addBill();
    const { user } = show(bill.id);
    const name = await screen.findByRole("textbox", { name: "Cari atau tambah nama" });
    await user.type(name, "beni{Enter}");
    await user.type(name, "Citra{Enter}");
    await waitFor(() => expect(stored(bill.id).members.map((member) => member.name)).toEqual(["Raka", "Beni", "Citra"]));
    expect(server.state.people.map((person) => person.name)).toEqual(["Raka", "Beni", "Ayu", "Citra"]);
  });

  it("gives an item to the people tapped, and to everyone again", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    expect(sharing("Rawon").getByRole("button", { name: "Semua" })).toHaveAttribute("aria-pressed", "true");
    await user.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toEqual([{ person_id: "beni", weight: 1 }]));
    await user.click(sharing("Rawon").getByRole("button", { name: "Ayu" }));
    await user.click(sharing("Rawon").getByRole("button", { name: "Saya" }));
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toEqual([]));
    expect(sharing("Rawon").getByRole("button", { name: "Semua" })).toHaveAttribute("aria-pressed", "true");
  });

  it("changes an item's portions and price, and removes it", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await user.click(await button("Ubah Rawon, Rp 60.000"));
    expect((await axe(screen.getByRole("dialog"))).violations).toEqual([]);
    await user.click(await button("Tambah porsi Beni"));
    await user.click(await button("Tambah porsi Beni"));
    await user.click(await button("Tambah porsi Ayu"));
    const price = screen.getByRole("textbox", { name: "Harga total" });
    await user.clear(price);
    await user.type(price, "75000");
    await user.click(inDialog("Simpan"));
    await waitFor(() => expect(stored(bill.id).lines[0]).toMatchObject({
      amount: 75_000, shares: [{ person_id: "beni", weight: 2 }, { person_id: "ayu", weight: 1 }],
    }));
    expect(sharing("Rawon").getByRole("button", { name: "Beni ×2" })).toBeInTheDocument();
    await user.click(await button("Ubah Rawon, Rp 75.000"));
    await user.click(inDialog("Hapus"));
    await waitFor(() => expect(stored(bill.id).lines).toEqual([]));
  });

  it("adds a discount as a lower amount and tax by what each ordered", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    for (const [kind, amount] of [["Diskon", "5000"], ["Pajak", "6000"]]) {
      await user.click(await button("Tambah pajak, biaya, atau diskon"));
      await user.selectOptions(screen.getByRole("combobox", { name: "Jenis" }), kind);
      await user.type(screen.getByRole("textbox", { name: "Jumlah" }), amount);
      await user.click(inDialog("Simpan"));
    }
    await waitFor(() => expect(stored(bill.id).charges).toEqual([
      { kind: "discount", label: "", amount: -5_000, spread: "ordered", included: false },
      { kind: "tax", label: "", amount: 6_000, spread: "ordered", included: false },
    ]));
  });

  it("explains a difference and fixes it in one tap", async () => {
    const bill = dinner({ printed_total: 65_000 });
    const { user } = show(bill.id);
    expect(await screen.findByText("Selisih Rp 5.000")).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: "Kirim lewat WhatsApp" })).not.toBeInTheDocument();
    await user.click(await button("Catat selisih sebagai biaya"));
    await waitFor(() => expect(stored(bill.id)).toMatchObject({ ready: true, charges: [{ kind: "other", amount: 5_000, spread: "equal" }] }));
    expect(await screen.findByRole("link", { name: "Kirim lewat WhatsApp" })).toBeInTheDocument();
  });

  it("is deleted after asking", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    await user.click(await button("Tindakan lain"));
    await user.click(screen.getByRole("menuitem", { name: "Hapus tagihan" }));
    expect(server.state.bills.size).toBe(1);
    await user.click(inDialog("Ya, hapus"));
    expect(await screen.findByText("Belum ada tagihan")).toBeInTheDocument();
  });
});

describe("saving", () => {
  it("keeps a change after a failed save and sends it on another try", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    server.state.fail = { method: "PUT", path: /./, error: new TypeError("offline") };
    await user.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    const alert = await screen.findByRole("alert");
    expect(sharing("Rawon").getByRole("button", { name: "Beni" })).toHaveAttribute("aria-pressed", "true");
    await user.click(within(alert).getByRole("button", { name: "Coba lagi" }));
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toHaveLength(1));
    expect(await screen.findByText("Tersimpan")).toBeInTheDocument();
  });

  it("never overwrites a newer copy", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    server.state.bills.set(bill.id, { ...stored(bill.id), version: 9, title: "Dari ponsel" });
    await user.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    await user.click(within(await screen.findByRole("alert")).getByRole("button"));
    expect(await screen.findByDisplayValue("Dari ponsel")).toBeInTheDocument();
    expect(stored(bill.id)).toMatchObject({ version: 9, title: "Dari ponsel" });
    await user.click(sharing("Rawon").getByRole("button", { name: "Ayu" }));
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toEqual([{ person_id: "ayu", weight: 1 }]));
  });

  it("takes back a change the server refuses and says why", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    server.state.fail = { method: "PUT", path: /./, error: new ApiError(409, { code: "split_bill_member_paid", message: "Beni sudah lunas." }) };
    await user.click(screen.getAllByRole("button", { name: "Beni", pressed: true })[0]);
    expect(await screen.findByText("Beni sudah lunas.")).toBeInTheDocument();
    expect(screen.getAllByRole("button", { name: "Beni", pressed: true })).toHaveLength(1);
    expect(stored(bill.id).members).toHaveLength(3);
  });

  it("sends quick taps together, and what is left when the page closes", async () => {
    const bill = dinner();
    const { user, unmount } = show(bill.id);
    await button("Ubah Rawon, Rp 60.000");
    fireEvent.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    fireEvent.click(sharing("Rawon").getByRole("button", { name: "Ayu" }));
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toHaveLength(2));
    expect(saves()).toHaveLength(1);
    await user.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    unmount();
    await waitFor(() => expect(stored(bill.id).lines[0].shares).toEqual([{ person_id: "ayu", weight: 1 }]));
  });
});

describe("sending", () => {
  it("asks for the account once and remembers it with the payer", async () => {
    const bill = dinner();
    const { container, user } = show(bill.id);
    await user.type(await screen.findByRole("combobox", { name: "Bank atau e-wallet" }), "BCA");
    await user.type(screen.getByRole("textbox", { name: "Nomor" }), "0000000001{Enter}");
    expect(await screen.findByText("BCA 0000000001")).toBeInTheDocument();
    await waitFor(() => expect(stored(bill.id).payments).toEqual([{ provider: "BCA", number: "0000000001", holder: "" }]));
    expect(server.state.people[0].payments).toHaveLength(1);
    await screen.findByRole("link", { name: "Kirim lewat WhatsApp" });
    expect((await axe(container)).violations).toEqual([]);
  });

  it("holds sending until a typed account is stored, and stores it on leaving the fields", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await screen.findByRole("link", { name: "Kirim lewat WhatsApp" });
    await user.type(screen.getByRole("combobox", { name: "Bank atau e-wallet" }), "BCA");
    await user.type(screen.getByRole("textbox", { name: "Nomor" }), "0000000001");
    expect(screen.queryByRole("link", { name: "Kirim lewat WhatsApp" })).not.toBeInTheDocument();
    expect(screen.getByText("Lengkapi dulu rekening di atas, atau kosongkan.")).toBeInTheDocument();
    await user.click(screen.getByText("Lengkapi dulu rekening di atas, atau kosongkan."));
    expect(await screen.findByRole("link", { name: "Kirim lewat WhatsApp" })).toBeInTheDocument();
    expect(stored(bill.id).payments).toEqual([{ provider: "BCA", number: "0000000001", holder: "" }]);
  });

  it("opens one chat per person, remembers the way, and asks only for a missing number", async () => {
    const bill = dinner();
    const { user, unmount } = show(bill.id);
    await user.click(await screen.findByRole("radio", { name: "Satu per satu" }));
    const beni = await screen.findByRole("link", { name: "Kirim ke Beni" });
    expect(beni).toHaveAttribute("href", "https://wa.me/6281200000001?text=Halo");
    expect(beni).toHaveAttribute("target", "_blank");
    beni.addEventListener("click", (event) => event.preventDefault());
    await user.click(beni);
    expect(await screen.findByRole("link", { name: "Buka lagi chat Beni" })).toBeInTheDocument();
    await user.type(screen.getByRole("textbox", { name: "Nomor WhatsApp Ayu" }), "081200000002{Enter}");
    expect(await screen.findByRole("link", { name: "Kirim ke Ayu" })).toHaveAttribute("href", "https://wa.me/081200000002?text=Halo");
    unmount();
    show(bill.id);
    expect(await screen.findByRole("radio", { name: "Satu per satu" })).toHaveAttribute("aria-checked", "true");
  });

  it("offers no message made from the previous version while a change is being saved", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await screen.findByRole("link", { name: "Kirim lewat WhatsApp" });
    let release = () => {};
    server.state.hold = { path: /^\/split-bills\/bill-1$/, until: new Promise((resolve) => { release = resolve; }) };
    await user.click(sharing("Rawon").getByRole("button", { name: "Beni" }));
    expect(screen.queryByRole("link", { name: "Kirim lewat WhatsApp" })).not.toBeInTheDocument();
    release();
    expect(await screen.findByRole("link", { name: "Kirim lewat WhatsApp" })).toBeInTheDocument();
  });

  it("copies the message", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await user.click(await button("Salin"));
    expect(await navigator.clipboard.readText()).toBe("Grup Warung Senja");
  });
});

describe("repayments", () => {
  const transfer = { id: "tx-1", name: "Transfer dari Beni", amount: 20_000, date: "2026-12-29T08:00:00Z" };

  it("marks only after a tap, by hand or by the transfer that arrived", async () => {
    const bill = dinner();
    server.state.suggestions = { beni: [transfer] };
    const { user } = show(bill.id);
    const suggestion = await screen.findByRole("button", { name: /^Ini pembayaran Beni/ });
    expect(stored(bill.id).progress?.paid).toBe(0);
    await user.click(suggestion);
    await waitFor(() => expect(stored(bill.id).members[1].paid_by).toBe("transaction"));
    await user.click(await button("Tandai Ayu lunas"));
    await waitFor(() => expect(stored(bill.id).members[2].paid_by).toBe("hand"));
    expect(await screen.findByText(/^2 dari 2 lunas/)).toBeInTheDocument();
    await user.click(await button("Batalkan tanda lunas Ayu"));
    await waitFor(() => expect(stored(bill.id).members[2].paid).toBe(false));
  });

  it("says when the share changed after it was paid", async () => {
    const bill = dinner();
    server.state.bills.set(bill.id, { ...stored(bill.id), members: stored(bill.id).members.map((member) => (
      member.person_id === "beni" ? { ...member, paid: true, paid_by: "hand", paid_share: 15_000 } : member)) });
    show(bill.id);
    expect(await screen.findByText("Bagiannya Rp 15.000 saat ditandai lunas.")).toBeInTheDocument();
  });

  it("links the owner's spending when asked and unlinks it", async () => {
    const bill = dinner();
    server.state.expenses = [{ id: "expense-1", name: "Warung Senja", amount: 60_000, date: "2026-12-29T08:00:00Z" }];
    const { user } = show(bill.id);
    await user.click(await button("Tautkan pengeluaran Warung Senja"));
    await waitFor(() => expect(stored(bill.id).expense?.id).toBe("expense-1"));
    await user.click(await button("Lepas"));
    await waitFor(() => expect(stored(bill.id).expense).toBeNull());
  });

  it("offers no tracking when someone else paid", async () => {
    const bill = dinner();
    const { user } = show(bill.id);
    await user.selectOptions(await screen.findByRole("combobox", { name: "Dibayar oleh" }), "Beni");
    await waitFor(() => expect(stored(bill.id)).toMatchObject({ payer_person_id: "beni", payments: [{ provider: "DANA" }] }));
    await waitFor(() => expect(screen.queryByRole("button", { name: /lunas$/ })).not.toBeInTheDocument());
  });
});
