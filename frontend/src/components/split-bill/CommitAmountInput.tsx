"use client";

import { useEffect, useState, type ComponentProps } from "react";
import { AmountInput } from "@/components/ui/AmountInput";

/** An amount on a page that saves itself: it reports on Enter and on leaving, like `CommitInput`. */
export function CommitAmountInput({ value, onCommit, ...input }: {
  onCommit: (value: string) => void;
} & Omit<ComponentProps<typeof AmountInput>, "onValue" | "onCommit" | "ref">) {
  const [text, setText] = useState(value);
  useEffect(() => setText(value), [value]);
  return <AmountInput {...input} value={text} onValue={setText} onCommit={() => { if (text !== value) onCommit(text); }} />;
}
