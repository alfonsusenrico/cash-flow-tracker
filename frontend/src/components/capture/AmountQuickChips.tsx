"use client";

import { useTranslations } from "next-intl";
import { maskedTag } from "@/components/transactions/rows";
import type { CaptureMode } from "./types";

const QUICK_ADD = [10_000, 20_000, 50_000, 100_000, 500_000];
const TRANSFER_SHARES = [25, 50] as const;

/**
 * Mode- and balance-aware quick amount chips for Catat transaksi.
 * - Liquid Pengeluaran: `+10k..+500k` disabled when adding would exceed spendable balance, plus `Semua`.
 * - Credit Pengeluaran & Pemasukan: unconstrained `+10k..+500k`.
 * - Liquid-source Perpindahan: `25%`, `50%`, and `Semua` derived from spendable balance.
 * - Credit-target Perpindahan: `Bayar bulan ini` (next open bill) and `Bayar semua utang` (when total owed exceeds next bill).
 */
export function AmountQuickChips({
  mode,
  parsedAmount,
  isLiquidSource,
  spendableBalance,
  hasLiquidCap,
  disabled,
  nextBillLeft,
  totalCreditOwed,
  money,
  onSetAmount,
}: {
  mode: CaptureMode;
  parsedAmount: number;
  isLiquidSource: boolean;
  spendableBalance: number;
  hasLiquidCap: boolean;
  disabled: boolean;
  nextBillLeft: number | null;
  totalCreditOwed: number | null;
  money: (amount: number) => string;
  onSetAmount: (amount: number) => void;
}) {
  const t = useTranslations("capture");

  const showMonthBill = mode === "movement" && nextBillLeft !== null && nextBillLeft > 0;
  const showAllCredit =
    mode === "movement" &&
    totalCreditOwed !== null &&
    totalCreditOwed > 0 &&
    (!showMonthBill || totalCreditOwed > nextBillLeft);

  const billChips = (showMonthBill || showAllCredit) && (
    <div className="quick-chips" role="group" aria-label={t("bill.groupLabel")}>
      {showMonthBill && (
        <button
          type="button"
          className="ws-btn tabular-nums"
          disabled={disabled}
          onClick={() => onSetAmount(nextBillLeft)}
        >
          {t.rich("bill.payMonth", { amount: maskedTag(money(nextBillLeft)) })}
        </button>
      )}
      {showAllCredit && (
        <button
          type="button"
          className="ws-btn tabular-nums"
          disabled={disabled}
          onClick={() => onSetAmount(totalCreditOwed)}
        >
          {t.rich("bill.payAll", { amount: maskedTag(money(totalCreditOwed)) })}
        </button>
      )}
    </div>
  );

  if (mode === "movement" && isLiquidSource && hasLiquidCap) {
    return (
      <>
        {billChips}
        <div className="quick-chips" role="group" aria-label={t("fields.quickPick")}>
          {TRANSFER_SHARES.map((pct) => {
            const shareAmount = Math.floor((spendableBalance * pct) / 100);
            return (
              <button
                key={pct}
                type="button"
                className="ws-btn tabular-nums"
                disabled={disabled || shareAmount <= 0 || parsedAmount === shareAmount}
                onClick={() => onSetAmount(shareAmount)}
              >
                {t("fields.quickPercent", { pct: String(pct) })}
              </button>
            );
          })}
          <button
            type="button"
            className="ws-btn tabular-nums"
            disabled={disabled || spendableBalance <= 0 || parsedAmount === spendableBalance}
            onClick={() => onSetAmount(spendableBalance)}
          >
            {t("fields.quickAll")}
          </button>
        </div>
      </>
    );
  }

  const capLiquidExpense = mode === "expense" && isLiquidSource && hasLiquidCap;

  return (
    <>
      {billChips}
      <div className="quick-chips" role="group" aria-label={t("fields.quickAdd")}>
        {QUICK_ADD.map((increment) => {
          const nextAmount = (parsedAmount || 0) + increment;
          const over = capLiquidExpense && nextAmount > spendableBalance;
          return (
            <button
              key={increment}
              type="button"
              className="ws-btn tabular-nums"
              disabled={disabled || over}
              onClick={() => onSetAmount(nextAmount)}
            >
              +{increment / 1_000}k
            </button>
          );
        })}
        {capLiquidExpense && (
          <button
            type="button"
            className="ws-btn tabular-nums"
            disabled={disabled || spendableBalance <= 0 || parsedAmount === spendableBalance}
            onClick={() => onSetAmount(spendableBalance)}
          >
            {t("fields.quickAll")}
          </button>
        )}
      </div>
    </>
  );
}
