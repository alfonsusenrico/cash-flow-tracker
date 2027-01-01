"use client";

import { forwardRef, useEffect, useImperativeHandle, useRef, useState, type InputHTMLAttributes } from "react";
import { useTranslations } from "next-intl";
import { readAmountText, readSumText, type AmountReading } from "@/lib/amountText";
import { activeRegionSetting } from "@/lib/i18n/runtime";

interface Props extends Omit<InputHTMLAttributes<HTMLInputElement>, "value" | "onChange" | "type" | "inputMode"> {
  id: string;
  /** The grouped whole amount the form holds. */
  value: string;
  /** Called with a grouped whole amount, or with "" while the text is empty or not clear. */
  onValue: (value: string) => void;
  /** Called on Enter and on leaving the field, unless the text is not clear; for pages that save by themselves. */
  onCommit?: () => void;
  /** Also takes a sum such as "50.000+20.000". */
  allowSum?: boolean;
}

/**
 * The rupiah amount field of every form. It keeps unfinished text such as "1,5j" to itself and hands the form only
 * whole amounts, so no form reads "25.000,00" as 2.500.000. While the text is not clear the form is not sent.
 */
export const AmountInput = forwardRef<HTMLInputElement, Props>(function AmountInput(
  { id, value, onValue, onCommit, allowSum = false, onBlur, onKeyDown, ...input },
  forwarded,
) {
  const t = useTranslations("common");
  const region = activeRegionSetting();
  const inputRef = useRef<HTMLInputElement>(null);
  useImperativeHandle(forwarded, () => inputRef.current as HTMLInputElement, []);
  const [reading, setReading] = useState<AmountReading | null>(null);
  const [refused, setRefused] = useState(false);
  // A value the form set itself, as a quick amount does, replaces what was typed.
  const current = reading && (reading.value ?? "") === value ? reading : null;
  const unclear = current !== null && current.value === null;
  const shown = current?.text ?? value;

  useEffect(() => {
    const form = inputRef.current?.form;
    if (!form || !unclear) return;
    const refuse = (event: Event) => {
      event.preventDefault();
      event.stopImmediatePropagation();
      setRefused(true);
      inputRef.current?.focus();
    };
    // On the form itself, so it runs before React's handler at the root.
    form.addEventListener("submit", refuse, true);
    return () => form.removeEventListener("submit", refuse, true);
  }, [unclear]);

  const commit = () => {
    if (unclear) setRefused(true);
    else onCommit?.();
  };

  const messageId = `${id}-unclear`;
  const showsMessage = unclear && refused;
  return (
    <>
      <input
        {...input}
        ref={inputRef}
        id={id}
        type="text"
        inputMode="numeric"
        autoComplete="off"
        value={shown}
        aria-invalid={showsMessage ? true : input["aria-invalid"]}
        aria-describedby={[showsMessage && messageId, input["aria-describedby"]].filter(Boolean).join(" ") || undefined}
        onChange={(event) => {
          const next = (allowSum ? readSumText : readAmountText)(event.target.value, shown, region);
          setReading(next);
          setRefused(false);
          onValue(next.value ?? "");
        }}
        onBlur={(event) => {
          if (!unclear) setReading(null);
          commit();
          onBlur?.(event);
        }}
        onKeyDown={(event) => {
          onKeyDown?.(event);
          // A form whose save button waits for an amount does not submit on Enter, so the reason shows here.
          if (event.key === "Enter" && (onCommit || unclear)) commit();
        }}
      />
      {showsMessage && (
        <span id={messageId} role="alert" className="err amount-unclear">
          {t("amountUnclear", region === "US" ? { whole: "25,000", short: "1.5jt" } : { whole: "25.000", short: "1,5jt" })}
        </span>
      )}
    </>
  );
});
