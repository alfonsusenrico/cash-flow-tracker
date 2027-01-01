import { groupDigits } from "@/lib/format";
import type { Region } from "@/i18n/language";

/** The units the sentence box reads too (`UNIT_MULTIPLIERS` in `capture_parsing.py`). */
const UNITS: Record<string, number> = { rb: 1_000, ribu: 1_000, k: 1_000, jt: 1_000_000, juta: 1_000_000 };
const UNIT_NAMES = Object.keys(UNITS);

/**
 * What an amount field shows and what it is worth. `value` is the grouped whole amount the form gets; it is null
 * while the text is not clear yet ("1,5", "50r"), and the field then keeps showing `text` as typed.
 */
export interface AmountReading {
  text: string;
  value: string | null;
}

const marksOf = (region: Region) => (region === "US" ? { group: ",", decimal: "." } : { group: ".", decimal: "," });
const onlyDigits = (text: string) => text.replace(/\D/g, "");
const occurrences = (text: string, mark: string) => text.split(mark).length - 1;

/** The number before a unit, where a single mark is a decimal one unless it groups three digits for the region. */
function unitNumber(text: string, region: Region): number {
  const { group } = marksOf(region);
  const last = Math.max(text.lastIndexOf("."), text.lastIndexOf(","));
  if (last < 0) return Number(text);
  const mark = text[last];
  const mixed = text.includes(".") && text.includes(",");
  const grouping = !mixed && (occurrences(text, mark) > 1 || (mark === group && text.length - last === 4));
  if (grouping) return Number(onlyDigits(text));
  return Number(`${onlyDigits(text.slice(0, last)) || "0"}.${onlyDigits(text.slice(last + 1)) || "0"}`);
}

/** A whole part with a fraction of at most two digits. Cents are dropped; a fraction of a tiny amount is unclear. */
function withFraction(whole: string, mark: string, fraction: string, region: Region): AmountReading {
  const grouped = groupDigits(whole, region) || "0";
  const clear = Number(fraction || "0") === 0 || Number(whole) >= 1_000;
  return { text: `${grouped}${mark}${fraction}`, value: clear ? grouped : null };
}

/**
 * Reads an amount field after a key press or a paste. `previous` is the text shown before it: removing a digit from
 * grouped digits ("1.500" to "1.50") must not turn the grouping mark into a decimal one, while "1.25" typed by hand
 * may still become "1.25jt".
 */
export function readAmountText(next: string, previous: string, region: Region): AmountReading {
  const text = next.replace(/^[\s+\-−–]+/, "").replace(/^(rp\.?|idr)/i, "").replace(/\s+/g, "").toLowerCase();
  const [, number = "", letters = ""] = /^([\d.,]*)([a-z]*)/.exec(text) ?? [];
  if (!onlyDigits(number)) return { text: "", value: "" };

  if (UNITS[letters]) {
    const grouped = groupDigits(Math.round(unitNumber(number, region) * UNITS[letters]), region);
    return { text: grouped, value: grouped };
  }
  if (letters && UNIT_NAMES.some((name) => name.startsWith(letters))) return { text: `${number}${letters}`, value: null };

  const grouped = groupDigits(number, region);
  const whole: AmountReading = { text: grouped, value: grouped };
  const { decimal } = marksOf(region);
  const last = Math.max(number.lastIndexOf("."), number.lastIndexOf(","));
  if (last < 0) return whole;
  const mark = number[last];
  const before = onlyDigits(number.slice(0, last));
  const after = number.slice(last + 1);
  if (occurrences(number, mark) > 1 || after.length > 2) return whole;
  if (number.slice(0, last).includes(mark === "." ? "," : ".")) return withFraction(before, mark, after, region);
  if (mark === decimal) return withFraction(before, mark, after, region);
  // A grouping mark with one or two digits after it: a decimal one only while it is being typed by hand.
  const added = number.length - previous.length;
  const typed = added === 1 && number.startsWith(previous) && (after.length < 2 || previous === number.slice(0, -1));
  const pasted = added > 1;
  return (typed || pasted) && before.length <= 3 ? withFraction(before, mark, after, region) : whole;
}

const OPERATOR = /([+\-*/])/;

/** An amount field that also takes a sum: each part between the operators is read like an amount of its own. */
export function readSumText(next: string, previous: string, region: Region): AmountReading {
  const text = next.replace(/^[\s+\-−–]+/, "");
  if (!OPERATOR.test(text)) return readAmountText(text, previous, region);
  const before = previous.split(OPERATOR);
  const parts = text.split(OPERATOR).map((part, index) => (index % 2 === 1 ? { text: part, value: part } : readAmountText(part, before[index] ?? "", region)));
  const shown = parts.map((part) => part.text).join("");
  const clear = parts.every((part) => part.value !== null);
  return { text: shown, value: clear ? parts.map((part) => part.value).join("") : null };
}
