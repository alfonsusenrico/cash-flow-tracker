import { isCreditAccountChoice, isLiquidAccountChoice, type AccountChoice } from "./accountOptions";

export interface BalanceAccount extends AccountChoice {
  name?: string;
  is_archived?: boolean;
  display_order?: number;
  created_at?: string;
  credit_limit?: number | null;
  credit_owed?: number;
  limit_left?: number | null;
  children?: BalanceAccount[];
}

export interface LiquidBalanceState {
  effectiveAccount: BalanceAccount | null;
  isLiquid: boolean;
  /** Effective available balance (including `alreadyTaken` on edits), or null when non-liquid/unknown. */
  available: number | null;
  /** Spendable non-negative amount for quick-amount chips. */
  spendable: number;
  /** Balance remaining after `amount`, or null when non-liquid/unknown. */
  remaining: number | null;
  /** Shortfall above `available` when `overBalance` is true, else 0. */
  shortfall: number;
  /** True when `amount > 0`, exceeds `alreadyTaken`, and exceeds `available`. */
  overBalance: boolean;
  /** True when `amount` takes more money than `alreadyTaken`. */
  takesMore: boolean;
}

export interface CreditLimitState {
  hasLimit: boolean;
  limitLeft: number | null;
  overBy: number;
  overLimit: boolean;
}

// Mirrors backend `resolve_effective_account` fallback order in `backend/app/routers/transactions.py`.
const PREFERRED_POCKET_NAMES = ["atm", "kantong utama", "main pocket", "utama", "tabungan", "checking"];

function accountKey(account: BalanceAccount): string {
  return String(account.id ?? account.account_id ?? "");
}

function flattenAccounts(accounts: BalanceAccount[]): BalanceAccount[] {
  const byId = new Map<string, BalanceAccount>();
  const add = (item: BalanceAccount) => {
    const id = accountKey(item);
    if (!id) return;
    if (!byId.has(id)) byId.set(id, item);
    for (const child of item.children ?? []) add(child);
  };
  for (const account of accounts) add(account);
  return [...byId.values()];
}

/**
 * Resolves a parent account to the active child pocket the backend actually debits/credits.
 * Standalone accounts and child pockets resolve to themselves.
 */
export function resolveEffectiveAccount(accountId: string, accounts: BalanceAccount[]): BalanceAccount | null {
  if (!accountId) return null;
  const flat = flattenAccounts(accounts);
  const selected = flat.find((item) => accountKey(item) === accountId);
  if (!selected) return null;

  const children = flat.filter((item) => String(item.parent_id ?? "") === accountId && !item.is_archived);
  if (children.length === 0) return selected;

  if (selected.default_pocket_id) {
    const configured = children.find((child) => accountKey(child) === String(selected.default_pocket_id));
    if (configured) return configured;
  }

  for (const preferred of PREFERRED_POCKET_NAMES) {
    const matched = children.find((child) => (child.name ?? "").toLowerCase().includes(preferred));
    if (matched) return matched;
  }

  const sorted = [...children].sort((a, b) => {
    const orderDiff = (a.display_order ?? 0) - (b.display_order ?? 0);
    if (orderDiff !== 0) return orderDiff;
    const createdDiff = String(a.created_at ?? "").localeCompare(String(b.created_at ?? ""));
    if (createdDiff !== 0) return createdDiff;
    return (a.name ?? "").toLowerCase().localeCompare((b.name ?? "").toLowerCase());
  });
  return sorted[0] ?? selected;
}

/**
 * Evaluates live liquid-balance availability and over-balance state for a debit or transfer source.
 * Mirrors backend `already_taken` / `takes_more` rules for edits so existing rows on negative accounts
 * remain editable unless the debit increases.
 */
export function liquidBalanceState({
  accountId,
  accounts,
  amount,
  alreadyTaken = 0,
}: {
  accountId: string;
  accounts: BalanceAccount[];
  amount: number;
  alreadyTaken?: number;
}): LiquidBalanceState {
  const effectiveAccount = resolveEffectiveAccount(accountId, accounts);
  if (!effectiveAccount || !isLiquidAccountChoice(effectiveAccount) || typeof effectiveAccount.balance !== "number") {
    return {
      effectiveAccount,
      isLiquid: Boolean(effectiveAccount && isLiquidAccountChoice(effectiveAccount)),
      available: null,
      spendable: 0,
      remaining: null,
      shortfall: 0,
      overBalance: false,
      takesMore: amount > alreadyTaken,
    };
  }

  const normalizedAmount = Number.isFinite(amount) && amount > 0 ? amount : 0;
  const normalizedTaken = Number.isFinite(alreadyTaken) && alreadyTaken > 0 ? alreadyTaken : 0;
  const available = effectiveAccount.balance + normalizedTaken;
  const spendable = Math.max(0, available);
  const takesMore = normalizedAmount > normalizedTaken;
  const overBalance = normalizedAmount > 0 && takesMore && normalizedAmount > available;
  const remaining = available - normalizedAmount;
  const shortfall = overBalance ? normalizedAmount - available : 0;

  return {
    effectiveAccount,
    isLiquid: true,
    available,
    spendable,
    remaining,
    shortfall,
    overBalance,
    takesMore,
  };
}

/** Evaluates non-blocking credit-limit status for credit expenses and credit edits. */
export function creditLimitState({
  account,
  amount,
  alreadyTaken = 0,
}: {
  account: BalanceAccount | null | undefined;
  amount: number;
  alreadyTaken?: number;
}): CreditLimitState {
  if (!account || !isCreditAccountChoice(account) || typeof account.credit_limit !== "number") {
    return { hasLimit: false, limitLeft: null, overBy: 0, overLimit: false };
  }
  const owed = typeof account.credit_owed === "number" ? account.credit_owed : Math.max(0, -(account.balance ?? 0));
  const baseLimitLeft = typeof account.limit_left === "number" ? account.limit_left : account.credit_limit - owed;
  const normalizedTaken = Number.isFinite(alreadyTaken) && alreadyTaken > 0 ? alreadyTaken : 0;
  const normalizedAmount = Number.isFinite(amount) && amount > 0 ? amount : 0;
  const limitLeft = baseLimitLeft + normalizedTaken;
  const remainingLimit = limitLeft - normalizedAmount;
  const overLimit = limitLeft < 0 || remainingLimit < 0;
  const overBy = remainingLimit < 0 ? Math.abs(remainingLimit) : 0;
  return { hasLimit: true, limitLeft, overBy, overLimit };
}
