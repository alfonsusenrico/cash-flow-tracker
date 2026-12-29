import { ApiError } from "@/lib/api";
import type { BillMember, LedgerRow, SplitBill, SplitPerson } from "@/lib/splitBills";

/**
 * A small in-memory stand-in for the split bill API, for component tests. Shares are the printed or summed total
 * divided by the members; the real arithmetic is the backend's and is tested there.
 */
export function createSplitBillServer() {
  const people: SplitPerson[] = [
    { id: "me", name: "Raka", phone: null, payments: [], is_self: true },
    { id: "beni", name: "Beni", phone: "6281200000001", payments: [{ provider: "DANA", number: "081200000001", holder: "" }], is_self: false },
    { id: "ayu", name: "Ayu", phone: null, payments: [], is_self: false },
  ];
  const state = {
    people,
    recent: [] as string[],
    bills: new Map<string, SplitBill>(),
    suggestions: {} as Record<string, LedgerRow[]>,
    expenses: [] as LedgerRow[],
    /** The next matching request fails with this. */
    fail: null as { method: string; path: RegExp; error: ApiError | TypeError } | null,
    /** Held requests wait until the test releases them. */
    hold: null as { path: RegExp; until: Promise<void> } | null,
    requests: [] as { method: string; path: string; body?: unknown }[],
  };

  function member(person: SplitPerson, known?: BillMember): BillMember {
    return known ? { ...known, has_phone: Boolean(person.phone) } : {
      person_id: person.id, name: person.name, is_self: person.is_self, has_phone: Boolean(person.phone),
      share: null, opened_at: null, paid: false, paid_by: null, paid_share: null,
    };
  }

  function compute(bill: SplitBill): SplitBill {
    const sum = [...bill.lines, ...bill.charges.filter((charge) => !charge.included)].reduce((total, row) => total + row.amount, 0);
    const total = bill.printed_total ?? sum;
    const problems: SplitBill["problems"] = !bill.lines.length ? ["no_lines"] : total !== sum ? ["difference"] : !bill.members.length ? ["no_members"] : [];
    const share = problems.length ? null : Math.floor(total / bill.members.length);
    const members = bill.members.map((row) => ({ ...row, share }));
    const owing = members.filter((row) => row.person_id !== bill.payer_person_id);
    const tracked = !problems.length && bill.payer_is_self;
    return {
      ...bill, members, total, difference: total - sum, problems, ready: !problems.length, people: members.length,
      progress: tracked ? {
        people: owing.length, paid: owing.filter((row) => row.paid).length,
        remaining: owing.filter((row) => !row.paid).reduce((rest, row) => rest + (row.share ?? 0), 0),
      } : null,
    };
  }

  function store(bill: SplitBill): { bill: SplitBill } {
    const next = compute({ ...bill, version: bill.version + 1 });
    state.bills.set(bill.id, next);
    return { bill: next };
  }

  function addBill(change: Partial<SplitBill> = {}): SplitBill {
    const id = `bill-${state.bills.size + 1}`;
    return store({
      id, title: "", bill_date: "2026-12-29", total: 0, printed_total: null, payer_name: "Raka", payer_is_self: true, people: 1,
      ready: false, progress: null, version: 0, message_language: "id", payer_person_id: "me", payments: people[0].payments,
      expense: null, photos: [], problems: [], difference: 0, lines: [], charges: [], members: [member(people[0])], ...change,
    }).bill;
  }

  async function respond(method: string, path: string, body?: unknown): Promise<unknown> {
    state.requests.push({ method, path, body });
    if (state.hold?.path.test(path)) await state.hold.until;
    if (state.fail && state.fail.method === method && state.fail.path.test(path)) {
      const { error } = state.fail;
      state.fail = null;
      throw error;
    }
    const [root, id, part, item, action] = path.slice(1).split("/");
    if (root === "split-people") {
      if (method === "GET") return { people: state.people.map((person) => ({ ...person })), recent: state.recent };
      if (method === "DELETE") {
        state.people = state.people.filter((person) => person.id !== id);
        return {};
      }
      const known = state.people.find((person) => person.id === id);
      const person: SplitPerson = { ...(known ?? { id: `person-${state.people.length}`, is_self: false }), ...(body as Omit<SplitPerson, "id" | "is_self">) };
      state.people = known ? state.people.map((row) => (row.id === id ? person : row)) : [...state.people, person];
      return { person };
    }
    if (!id) return method === "POST" ? { bill: addBill() } : { bills: [...state.bills.values()], can_read_photos: true };
    const bill = state.bills.get(id);
    if (!bill) throw new ApiError(404, { code: "split_bill_not_found", message: "Tagihan tidak ditemukan." });
    if (!part) {
      if (method === "GET") return { bill };
      if (method === "DELETE") return state.bills.delete(id);
      const input = body as SplitBill & { total: number | null; member_ids: string[]; expense_id: string | null };
      if (input.version !== bill.version) throw new ApiError(409, { code: "split_bill_changed", message: "Tagihan ini sudah diubah." });
      const payer = state.people.find((person) => person.id === input.payer_person_id);
      return store({
        ...bill, title: input.title, bill_date: input.bill_date, printed_total: input.total, payments: input.payments,
        payer_person_id: input.payer_person_id, payer_name: payer?.name ?? null, payer_is_self: payer?.is_self ?? false,
        message_language: input.message_language, lines: input.lines, charges: input.charges,
        expense: state.expenses.find((row) => row.id === input.expense_id) ?? null,
        members: input.member_ids.map((person) => member(
          state.people.find((row) => row.id === person)!, bill.members.find((row) => row.person_id === person))),
      });
    }
    if (part === "photos") {
      if (method === "DELETE") return store({ ...bill, photos: bill.photos.filter((photo) => photo.id !== item) });
      const photo = { id: `photo-${bill.photos.length + 1}` };
      state.bills.set(id, { ...bill, photos: [...bill.photos, photo] });
      return { photo };
    }
    if (part === "read") {
      return store({
        ...state.bills.get(id)!, title: "Kedai Awan", printed_total: 66_000,
        lines: [{ name: "Nasi Goreng", quantity: 2, amount: 60_000, shares: [] }],
        charges: [{ kind: "tax", label: "PB1 10%", amount: 6_000, spread: "ordered", included: false }],
      });
    }
    if (part === "messages") {
      return {
        group: { text: `Grup ${bill.title}`, link: `https://wa.me/?text=Grup` },
        people: bill.members.filter((row) => row.person_id !== bill.payer_person_id).map((row) => {
          const { phone } = state.people.find((person) => person.id === row.person_id)!;
          return {
            person_id: row.person_id, name: row.name, kind: "share", text: `Halo ${row.name}`,
            link: phone ? `https://wa.me/${phone.replace("+", "")}?text=Halo` : null, opened_at: row.opened_at,
          };
        }),
      };
    }
    if (part === "repayments") return { suggestions: state.suggestions, expenses: state.expenses };
    const change = action === "opened" ? { opened_at: "2026-12-29T08:00:00Z" }
      : method === "DELETE" ? { paid: false, paid_by: null, paid_share: null }
        : { paid: true, paid_by: (body as { transaction_id: string | null }).transaction_id ? "transaction" as const : "hand" as const, paid_share: bill.members.find((row) => row.person_id === item)!.share };
    if (action === "paid") state.suggestions = {};
    return store({ ...bill, members: bill.members.map((row) => (row.person_id === item ? { ...row, ...change } : row)) });
  }

  return { state, addBill, member, respond };
}
