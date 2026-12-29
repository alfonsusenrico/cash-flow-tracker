"use client";

import { useEffect, useState, type InputHTMLAttributes } from "react";

/** A field of a page that saves itself: it reports on Enter and on leaving, not on every key. */
export function CommitInput({ value, onCommit, format = (text) => text, ...input }: {
  value: string;
  onCommit: (value: string) => void;
  format?: (text: string) => string;
} & Omit<InputHTMLAttributes<HTMLInputElement>, "value" | "onChange" | "onBlur" | "onKeyDown">) {
  const [text, setText] = useState(value);
  useEffect(() => setText(value), [value]);
  const commit = () => {
    if (text !== value) onCommit(text);
  };
  return (
    <input
      {...input}
      value={text}
      onChange={(event) => setText(format(event.target.value))}
      onBlur={commit}
      onKeyDown={(event) => {
        if (event.key === "Enter") commit();
      }}
    />
  );
}
