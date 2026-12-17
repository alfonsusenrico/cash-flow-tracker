import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { creditLimitState, liquidBalanceState, resolveEffectiveAccount, type BalanceAccount } from "./accountBalance";
import {
  clearCaptureAccountMemory,
  pickDefaultExpenseAccount,
  pickDefaultIncomeAccount,
  pickDefaultMovementSource,
  readCaptureAccountMemory,
  rememberCaptureAccount,
} from "./captureDefaults";

describe("accountBalance", () => {
  const bcaParent: BalanceAccount = {
    id: "bca",
    name: "BCA",
    type: "bank",
    balance: 0,
    default_pocket_id: "utama",
    children: [
      { id: "utama", name: "Utama", type: "bank", parent_id: "bca", balance: 300_000 },
      { id: "harian", name: "Harian", type: "bank", parent_id: "bca", balance: 50_000 },
    ],
  };
  const jagoParent: BalanceAccount = {
    id: "jago",
    name: "Bank Jago",
    type: "bank",
    balance: 500_000,
    children: [
      { id: "tabungan", name: "Tabungan", type: "bank", parent_id: "jago", balance: 400_000 },
      { id: "main", name: "Kantong Utama", type: "bank", parent_id: "jago", balance: 100_000 },
    ],
  };
  const cash: BalanceAccount = { id: "cash", name: "Cash", type: "cash", balance: 40_000 };
  const negativeWallet: BalanceAccount = { id: "gopay", name: "GoPay", type: "ewallet", balance: -20_000 };
  const spaylater: BalanceAccount = {
    id: "spaylater",
    name: "SPayLater",
    type: "credit",
    balance: -1_314_000,
    credit_owed: 1_314_000,
    credit_limit: 3_000_000,
    limit_left: 1_686_000,
  };
  const accounts = [cash, bcaParent, jagoParent, negativeWallet, spaylater];

  it("resolves parent accounts to configured default pocket or preferred main pocket name", () => {
    expect(resolveEffectiveAccount("bca", accounts)?.id).toBe("utama");
    expect(resolveEffectiveAccount("jago", accounts)?.id).toBe("main");
    expect(resolveEffectiveAccount("harian", accounts)?.id).toBe("harian");
    expect(resolveEffectiveAccount("cash", accounts)?.id).toBe("cash");
  });

  it("evaluates liquid balance against the resolved default pocket and flags shortfalls without mutating amount", () => {
    const ok = liquidBalanceState({ accountId: "bca", accounts, amount: 250_000 });
    expect(ok).toMatchObject({ isLiquid: true, available: 300_000, spendable: 300_000, remaining: 50_000, shortfall: 0, overBalance: false });

    const over = liquidBalanceState({ accountId: "bca", accounts, amount: 320_000 });
    expect(over).toMatchObject({ isLiquid: true, available: 300_000, remaining: -20_000, shortfall: 20_000, overBalance: true });
  });

  it("respects alreadyTaken and takesMore rules for edits on existing debits and negative post-notification accounts", () => {
    // Existing 470k debit on an account now holding 30k: total available is 500k.
    const lowAccount: BalanceAccount = { id: "bayar", name: "Bayar Kredit", type: "bank", balance: 30_000 };
    expect(liquidBalanceState({ accountId: "bayar", accounts: [lowAccount], amount: 470_000, alreadyTaken: 470_000 })).toMatchObject({
      available: 500_000,
      overBalance: false,
      takesMore: false,
    });
    expect(liquidBalanceState({ accountId: "bayar", accounts: [lowAccount], amount: 500_000, alreadyTaken: 470_000 })).toMatchObject({
      available: 500_000,
      remaining: 0,
      overBalance: false,
      takesMore: true,
    });
    expect(liquidBalanceState({ accountId: "bayar", accounts: [lowAccount], amount: 520_000, alreadyTaken: 470_000 })).toMatchObject({
      available: 500_000,
      shortfall: 20_000,
      overBalance: true,
      takesMore: true,
    });

    // Negative balance after settled notification: keeping the same debit is allowed, raising it is blocked.
    expect(liquidBalanceState({ accountId: "gopay", accounts, amount: 50_000, alreadyTaken: 50_000 })).toMatchObject({
      available: 30_000,
      overBalance: false,
      takesMore: false,
    });
    expect(liquidBalanceState({ accountId: "gopay", accounts, amount: 55_000, alreadyTaken: 50_000 })).toMatchObject({
      available: 30_000,
      shortfall: 25_000,
      overBalance: true,
      takesMore: true,
    });
  });

  it("never enforces liquid balance caps on credit accounts and computes non-blocking credit limit state", () => {
    expect(liquidBalanceState({ accountId: "spaylater", accounts, amount: 5_000_000 })).toMatchObject({
      isLiquid: false,
      available: null,
      overBalance: false,
    });
    expect(creditLimitState({ account: spaylater, amount: 1_806_000 })).toMatchObject({
      hasLimit: true,
      limitLeft: 1_686_000,
      overBy: 120_000,
      overLimit: true,
    });
    expect(creditLimitState({ account: spaylater, amount: 1_806_000, alreadyTaken: 200_000 })).toMatchObject({
      hasLimit: true,
      limitLeft: 1_886_000,
      overBy: 0,
      overLimit: false,
    });
  });
});

describe("captureDefaults", () => {
  const zeroCash: BalanceAccount = { id: "cash", name: "Cash", type: "cash", balance: 0 };
  const smallCash: BalanceAccount = { id: "wallet", name: "GoPay", type: "ewallet", balance: 40_000 };
  const bca: BalanceAccount = { id: "bca", name: "BCA", type: "bank", balance: 500_000 };
  const bayarKredit: BalanceAccount = { id: "bayar", name: "Bayar Kredit", type: "bank", balance: 5_000_000 };
  const spaylater: BalanceAccount = { id: "spaylater", name: "SPayLater", type: "credit", balance: -4_400_000, credit_owed: 4_400_000 };
  const liquid = [zeroCash, smallCash, bca, bayarKredit];
  const all = [...liquid, spaylater];

  beforeEach(() => {
    const store = new Map<string, string>();
    Object.defineProperty(window, "localStorage", {
      configurable: true,
      value: {
        getItem: (key: string) => store.get(key) ?? null,
        setItem: (key: string, value: string) => { store.set(key, String(value)); },
        removeItem: (key: string) => { store.delete(key); },
        clear: () => { store.clear(); },
      },
    });
    clearCaptureAccountMemory();
  });
  afterEach(() => clearCaptureAccountMemory());

  it("persists and reads remembered accounts per mode", () => {
    rememberCaptureAccount("expense", "bca");
    rememberCaptureAccount("creditPaymentSource", "bayar");
    expect(readCaptureAccountMemory()).toEqual({ expense: "bca", creditPaymentSource: "bayar" });
  });

  it("skips zero-balance accounts for expense defaults and prefers remembered funded accounts", () => {
    expect(pickDefaultExpenseAccount(liquid, all)).toBe("wallet");
    expect(pickDefaultExpenseAccount(liquid, all, "cash")).toBe("wallet");
    expect(pickDefaultExpenseAccount(liquid, all, "bca")).toBe("bca");
    expect(pickDefaultExpenseAccount([zeroCash], [zeroCash])).toBe("cash");
  });

  it("remembers income accounts even with zero balance", () => {
    expect(pickDefaultIncomeAccount(liquid, "cash")).toBe("cash");
    expect(pickDefaultIncomeAccount(liquid, "missing")).toBe("cash");
  });

  it("picks a liquid source covering a credit bill instead of low-balance cash", () => {
    const chosen = pickDefaultMovementSource({
      liquidAccounts: liquid,
      allAccounts: all,
      movementAccountIds: all.map((a) => a.id!),
      targetId: "spaylater",
      targetIsCredit: true,
      amount: 4_400_000,
      memory: {},
    });
    expect(chosen).toBe("bayar");

    // When no single liquid account covers the bill, picks the highest-funded liquid account.
    const highest = pickDefaultMovementSource({
      liquidAccounts: [zeroCash, smallCash, bca],
      allAccounts: [zeroCash, smallCash, bca, spaylater],
      movementAccountIds: ["cash", "wallet", "bca", "spaylater"],
      targetId: "spaylater",
      targetIsCredit: true,
      amount: 4_400_000,
      memory: {},
    });
    expect(highest).toBe("bca");
  });
});
