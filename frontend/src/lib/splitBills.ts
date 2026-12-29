import { api } from "@/lib/api";

/** Shared bills (split-bill): the API's shapes, the calls, and the photo preparation before an upload. */

export type ChargeKind = "tax" | "service" | "delivery" | "discount" | "other";
export type Spread = "ordered" | "equal";
export type MessageLanguage = "id" | "en";
export type BillProblem = "no_lines" | "difference" | "total_not_positive" | "no_members" | "payer_missing" | "negative_share";

export interface Payment {
  provider: string;
  number: string;
  holder: string;
}

export interface SplitPerson {
  id: string;
  name: string;
  phone: string | null;
  payments: Payment[];
  is_self: boolean;
}

export interface LineShare {
  person_id: string;
  weight: number;
}

export interface BillLine {
  name: string;
  quantity: number;
  amount: number;
  /** Empty: everyone in the bill shares it. */
  shares: LineShare[];
}

export interface BillCharge {
  kind: ChargeKind;
  label: string;
  amount: number;
  spread: Spread;
  included: boolean;
}

export interface BillMember {
  person_id: string;
  name: string;
  is_self: boolean;
  has_phone: boolean;
  share: number | null;
  opened_at: string | null;
  paid: boolean;
  paid_by: "hand" | "transaction" | null;
  /** The share when it was marked as paid; the bill can change after that. */
  paid_share: number | null;
}

export interface BillProgress {
  people: number;
  paid: number;
  remaining: number;
}

export interface BillSummary {
  id: string;
  title: string;
  bill_date: string;
  total: number;
  printed_total: number | null;
  payer_name: string | null;
  payer_is_self: boolean;
  people: number;
  ready: boolean;
  /** Only for a complete bill the owner paid. */
  progress: BillProgress | null;
}

export interface LedgerRow {
  id: string;
  name: string | null;
  amount: number;
  date: string;
}

export interface SplitBill extends BillSummary {
  version: number;
  message_language: MessageLanguage;
  payer_person_id: string | null;
  payments: Payment[];
  expense: LedgerRow | null;
  photos: { id: string }[];
  problems: BillProblem[];
  /** The printed total less what the items and charges add up to. */
  difference: number;
  lines: BillLine[];
  charges: BillCharge[];
  members: BillMember[];
}

export interface PersonMessage {
  person_id: string;
  name: string;
  /** What this person owes, or the payer's summary of who owes what. */
  kind: "share" | "summary";
  text: string;
  link: string | null;
  opened_at: string | null;
}

export interface BillMessages {
  group: { text: string; link: string };
  people: PersonMessage[];
}

export interface Repayments {
  suggestions: Record<string, LedgerRow[]>;
  expenses: LedgerRow[];
}

export const PHOTO_LIMIT = 5;
export const PAYMENT_LIMIT = 5;
export const PHOTO_TYPES = "image/jpeg,image/png,image/webp";
export const DEFAULT_SPREAD: Record<ChargeKind, Spread> = {
  tax: "ordered", service: "ordered", discount: "ordered", delivery: "equal", other: "equal",
};

type BillAnswer = { bill: SplitBill };
const only = async (answer: Promise<BillAnswer>) => (await answer).bill;

export const getBills = () => api.get<{ bills: BillSummary[] }>("/split-bills");
export const getPeople = () => api.get<{ people: SplitPerson[]; recent: string[] }>("/split-people");
export const getBill = (id: string) => only(api.get(`/split-bills/${id}`));
export const createBill = () => only(api.post("/split-bills"));
export const deleteBill = (id: string) => api.del(`/split-bills/${id}`);
export const getMessages = (id: string) => api.get<BillMessages>(`/split-bills/${id}/messages`);
export const getRepayments = (id: string) => api.get<Repayments>(`/split-bills/${id}/repayments`);
export const deletePhoto = (id: string, photo: string) => api.del(`/split-bills/${id}/photos/${photo}`);
export const photoUrl = (id: string, photo: string) => `/api/split-bills/${id}/photos/${photo}`;
export const readPhotos = (id: string, replace: boolean) => only(api.post(`/split-bills/${id}/read`, { replace }));
export const markOpened = (id: string, person: string) => api.post(`/split-bills/${id}/members/${person}/opened`);
export const markPaid = (id: string, person: string, transactionId: string | null) =>
  only(api.post(`/split-bills/${id}/members/${person}/paid`, { transaction_id: transactionId }));
export const unmarkPaid = (id: string, person: string) => only(api.del(`/split-bills/${id}/members/${person}/paid`));
export const deletePerson = (id: string) => api.del(`/split-people/${id}`);

export type PersonInput = Pick<SplitPerson, "name" | "phone" | "payments">;

export async function savePerson(id: string | null, input: PersonInput): Promise<SplitPerson> {
  const answer = id
    ? api.put<{ person: SplitPerson }>(`/split-people/${id}`, input)
    : api.post<{ person: SplitPerson }>("/split-people", input);
  return (await answer).person;
}

export function saveBill(bill: SplitBill): Promise<SplitBill> {
  return only(api.put(`/split-bills/${bill.id}`, {
    version: bill.version,
    title: bill.title,
    bill_date: bill.bill_date,
    total: bill.printed_total,
    payer_person_id: bill.payer_person_id,
    payments: bill.payments,
    expense_id: bill.expense?.id ?? null,
    message_language: bill.message_language,
    member_ids: bill.members.map((member) => member.person_id),
    lines: bill.lines,
    charges: bill.charges,
  }));
}

/* Changes to a bill. Each is a pure step, so it can be applied again on a newer copy (useBillEditor). */

export function withMember(bill: SplitBill, person: SplitPerson): SplitBill {
  if (bill.members.some((member) => member.person_id === person.id)) return bill;
  const member: BillMember = {
    person_id: person.id, name: person.name, is_self: person.is_self, has_phone: Boolean(person.phone),
    share: null, opened_at: null, paid: false, paid_by: null, paid_share: null,
  };
  return { ...bill, members: [...bill.members, member] };
}

export function withoutMember(bill: SplitBill, personId: string): SplitBill {
  return {
    ...bill,
    members: bill.members.filter((member) => member.person_id !== personId),
    lines: bill.lines.map((line) => ({ ...line, shares: line.shares.filter((share) => share.person_id !== personId) })),
  };
}

export function withPayer(bill: SplitBill, person: SplitPerson): SplitBill {
  const next = withMember(bill, person);
  return {
    ...next, payer_person_id: person.id, payer_name: person.name, payer_is_self: person.is_self,
    payments: person.payments, expense: person.is_self ? bill.expense : null,
  };
}

export function withLine(bill: SplitBill, index: number, line: BillLine | null): SplitBill {
  const lines = [...bill.lines];
  if (line === null) lines.splice(index, 1);
  else lines[index] = line;
  return { ...bill, lines };
}

export function withCharge(bill: SplitBill, index: number, charge: BillCharge | null): SplitBill {
  const charges = [...bill.charges];
  if (charge === null) charges.splice(index, 1);
  else charges[index] = charge;
  return { ...bill, charges };
}

/** Tap a person on an item: "everyone" becomes only them, and naming every member is "everyone" again. */
export function toggleShare(line: BillLine, personId: string, memberIds: string[]): BillLine {
  const named = line.shares.some((share) => share.person_id === personId);
  const shares = named
    ? line.shares.filter((share) => share.person_id !== personId)
    : [...line.shares, { person_id: personId, weight: 1 }];
  const everyoneOnce = shares.length === memberIds.length && shares.every((share) => share.weight === 1);
  return { ...line, shares: everyoneOnce ? [] : shares };
}

const PHOTO_MAX_SIDE = 2200;
const PHOTO_QUALITY = 0.85;

/** The photo upright and at most 2200 px, so a phone picture uploads fast; the original when it cannot be drawn. */
export async function shrinkPhoto(file: File): Promise<File> {
  try {
    const image = await createImageBitmap(file, { imageOrientation: "from-image" });
    const scale = Math.min(1, PHOTO_MAX_SIDE / Math.max(image.width, image.height));
    const canvas = document.createElement("canvas");
    canvas.width = Math.round(image.width * scale);
    canvas.height = Math.round(image.height * scale);
    const context = canvas.getContext("2d");
    if (!context) return file;
    // A transparent picture would otherwise turn black as JPEG.
    context.fillStyle = "#fff";
    context.fillRect(0, 0, canvas.width, canvas.height);
    context.drawImage(image, 0, 0, canvas.width, canvas.height);
    image.close();
    const blob = await new Promise<Blob | null>((resolve) => canvas.toBlob(resolve, "image/jpeg", PHOTO_QUALITY));
    return blob ? new File([blob], "bill.jpg", { type: "image/jpeg" }) : file;
  } catch {
    // The server checks the original and names the problem.
    return file;
  }
}

export async function uploadPhoto(billId: string, file: File): Promise<{ id: string }> {
  const body = new FormData();
  body.append("file", await shrinkPhoto(file));
  return (await api.upload<{ photo: { id: string } }>(`/split-bills/${billId}/photos`, body)).photo;
}
