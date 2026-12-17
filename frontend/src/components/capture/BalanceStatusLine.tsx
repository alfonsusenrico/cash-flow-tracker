"use client";

import { useTranslations } from "next-intl";
import { maskedTag } from "@/components/transactions/rows";
import type { CreditLimitState, LiquidBalanceState } from "@/lib/accountBalance";

/**
 * Live inline balance or credit-limit feedback under an amount input.
 * Liquid over-balance renders an accessible alert; credit over-limit stays a non-blocking warning.
 */
export function BalanceStatusLine({
  id,
  amount,
  liquid,
  credit,
  money,
}: {
  id: string;
  amount: number;
  liquid?: LiquidBalanceState | null;
  credit?: CreditLimitState | null;
  money: (amount: number) => string;
}) {
  const t = useTranslations("capture");

  if (liquid?.isLiquid && liquid.available !== null) {
    if (liquid.overBalance) {
      return (
        <p id={id} className="err tabular-nums" role="alert">
          {t.rich("balance.exceeds", {
            available: maskedTag(money(Math.max(0, liquid.available))),
            shortfall: maskedTag(money(liquid.shortfall)),
          })}
        </p>
      );
    }
    if (amount > 0 && liquid.remaining !== null) {
      return (
        <p id={id} className="hint tabular-nums">
          {t.rich("balance.remaining", { amount: maskedTag(money(liquid.remaining)) })}
        </p>
      );
    }
    if (liquid.available <= 0) {
      return (
        <p id={id} className="hint c-warning">
          {t("balance.empty")}
        </p>
      );
    }
    return (
      <p id={id} className="hint tabular-nums">
        {t.rich("balance.available", { amount: maskedTag(money(liquid.available)) })}
      </p>
    );
  }

  if (credit?.hasLimit && credit.limitLeft !== null) {
    if (credit.limitLeft < 0) {
      return (
        <p id={id} className="hint c-warning tabular-nums">
          {t("credit.overLimit")}
        </p>
      );
    }
    if (credit.overLimit && credit.overBy > 0) {
      return (
        <p id={id} className="hint c-warning tabular-nums">
          {t.rich("credit.overLimitBy", { amount: maskedTag(money(credit.overBy)) })}
        </p>
      );
    }
    return (
      <p id={id} className="hint tabular-nums">
        {t.rich("credit.limitLeft", { amount: maskedTag(money(credit.limitLeft)) })}
      </p>
    );
  }

  return null;
}
