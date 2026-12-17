import { resolveEffectiveAccount, type BalanceAccount } from "./accountBalance";

export type CaptureAccountSlot = "expense" | "income" | "movementSource" | "creditPaymentSource";

export type CaptureAccountMemory = Partial<Record<CaptureAccountSlot, string>>;

const STORAGE_KEY = "cft:capture:lastAccount";

function accountKey(account: BalanceAccount): string {
  return String(account.id ?? account.account_id ?? "");
}

function effectiveBalance(accountId: string, allAccounts: BalanceAccount[]): number | null {
  const effective = resolveEffectiveAccount(accountId, allAccounts);
  return typeof effective?.balance === "number" ? effective.balance : null;
}

function effectiveId(accountId: string, allAccounts: BalanceAccount[]): string {
  const effective = resolveEffectiveAccount(accountId, allAccounts);
  return effective ? accountKey(effective) : accountId;
}

export function readCaptureAccountMemory(): CaptureAccountMemory {
  if (typeof window === "undefined") return {};
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as unknown;
    if (!parsed || typeof parsed !== "object") return {};
    const record = parsed as Record<string, unknown>;
    const memory: CaptureAccountMemory = {};
    for (const key of ["expense", "income", "movementSource", "creditPaymentSource"] as const) {
      if (typeof record[key] === "string" && record[key]) memory[key] = record[key];
    }
    return memory;
  } catch {
    return {};
  }
}

export function rememberCaptureAccount(slot: CaptureAccountSlot, accountId: string): void {
  if (typeof window === "undefined" || !accountId) return;
  try {
    const current = readCaptureAccountMemory();
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify({ ...current, [slot]: accountId }));
  } catch {
    // Private browsing or storage quotas must never block saving a transaction.
  }
}

export function clearCaptureAccountMemory(): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.removeItem(STORAGE_KEY);
  } catch {
    // Ignore storage cleanup failures.
  }
}

/** Picks the default liquid account for Pengeluaran: remembered funded -> first funded -> remembered -> first liquid. */
export function pickDefaultExpenseAccount(
  liquidAccounts: BalanceAccount[],
  allAccounts: BalanceAccount[],
  rememberedId?: string,
): string {
  if (liquidAccounts.length === 0) return "";
  const ids = liquidAccounts.map(accountKey);
  const hasFunds = (id: string) => (effectiveBalance(id, allAccounts) ?? 0) > 0;
  if (rememberedId && ids.includes(rememberedId) && hasFunds(rememberedId)) return rememberedId;
  const firstFunded = ids.find(hasFunds);
  if (firstFunded) return firstFunded;
  if (rememberedId && ids.includes(rememberedId)) return rememberedId;
  return ids[0];
}

/** Picks the default liquid account for Pemasukan: remembered active -> first liquid. */
export function pickDefaultIncomeAccount(liquidAccounts: BalanceAccount[], rememberedId?: string): string {
  if (liquidAccounts.length === 0) return "";
  const ids = liquidAccounts.map(accountKey);
  if (rememberedId && ids.includes(rememberedId)) return rememberedId;
  return ids[0];
}

/**
 * Picks the default source for Perpindahan.
 * For credit-bill payments, prefers a remembered or active liquid account that covers `amount` (or the
 * highest-funded liquid account) so bill payments never open on an underfunded `Cash` account by default.
 */
export function pickDefaultMovementSource({
  liquidAccounts,
  allAccounts,
  movementAccountIds,
  initialSourceId,
  targetId,
  targetIsCredit,
  amount,
  memory,
}: {
  liquidAccounts: BalanceAccount[];
  allAccounts: BalanceAccount[];
  movementAccountIds: string[];
  initialSourceId?: string;
  targetId?: string;
  targetIsCredit: boolean;
  amount?: number | null;
  memory: CaptureAccountMemory;
}): string {
  if (initialSourceId && movementAccountIds.includes(initialSourceId)) return initialSourceId;
  if (liquidAccounts.length === 0) return "";

  const liquidIds = liquidAccounts.map(accountKey);
  const targetEffective = targetId ? effectiveId(targetId, allAccounts) : "";
  const eligible = liquidIds.filter((id) => !targetId || (id !== targetId && effectiveId(id, allAccounts) !== targetEffective));
  const candidates = eligible.length > 0 ? eligible : liquidIds;
  const balanceOf = (id: string) => effectiveBalance(id, allAccounts) ?? 0;

  if (targetIsCredit) {
    const needed = amount && amount > 0 ? amount : 1;
    const remembered = memory.creditPaymentSource;
    if (remembered && candidates.includes(remembered) && balanceOf(remembered) >= needed) return remembered;
    const covering = candidates.find((id) => balanceOf(id) >= needed);
    if (covering) return covering;
    if (remembered && candidates.includes(remembered) && balanceOf(remembered) > 0) return remembered;
    const funded = candidates.filter((id) => balanceOf(id) > 0);
    if (funded.length > 0) {
      return funded.reduce((best, id) => (balanceOf(id) > balanceOf(best) ? id : best), funded[0]);
    }
    if (remembered && candidates.includes(remembered)) return remembered;
    return candidates[0];
  }

  const remembered = memory.movementSource;
  if (remembered && candidates.includes(remembered) && balanceOf(remembered) > 0) return remembered;
  const firstFunded = candidates.find((id) => balanceOf(id) > 0);
  if (firstFunded) return firstFunded;
  if (remembered && candidates.includes(remembered)) return remembered;
  return candidates[0];
}
