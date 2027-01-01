import { describe, expect, it } from "vitest";
import type { Region } from "@/i18n/language";
import { readAmountText, readSumText } from "./amountText";

/** What the field shows after each key, starting empty. */
function type(keys: string, region: Region = "ID") {
  return [...keys].reduce((shown, key) => readAmountText(shown + key, shown, region).text, "");
}
const paste = (text: string, region: Region = "ID") => readAmountText(text, "", region);

describe("readAmountText", () => {
  it.each([
    ["25000", "25.000"],
    ["25.000", "25.000"],
    ["1.500.000", "1.500.000"],
    ["50rb", "50.000"],
    ["50 ribu", "50.000"],
    ["20k", "20.000"],
    ["1,5jt", "1.500.000"],
    ["1.5jt", "1.500.000"],
    ["1.25jt", "1.250.000"],
    ["2juta", "2.000.000"],
    ["007", "7"],
    ["abc", ""],
  ])("typed %s reads %s", (keys, expected) => {
    expect(type(keys)).toBe(expected);
  });

  it.each([
    ["Rp 25.000,00", "25.000"],
    ["Rp25.000", "25.000"],
    ["-Rp25.000,00", "25.000"],
    ["IDR 1.500.000,50", "1.500.000"],
    ["25,000.00", "25.000"],
    ["25,000", "25.000"],
    ["1.500.000,00", "1.500.000"],
    ["1.500jt", "1.500.000.000"],
    ["1,500jt", "1.500.000"],
    ["", ""],
  ])("pasted %s is worth %s", (text, expected) => {
    expect(paste(text).value).toBe(expected);
  });

  it.each(["1,5", "12,5", "12.50", "50r", "1,5j"])("%s is not clear and stays as typed", (keys) => {
    expect(paste(keys)).toEqual({ text: keys, value: null });
  });

  it("a decimal typed with the grouping mark is not clear until its unit follows", () => {
    expect(readAmountText("1.5", "1.", "ID")).toEqual({ text: "1.5", value: null });
    expect(readAmountText("1.50", "1.5", "ID")).toEqual({ text: "1.50", value: null });
    expect(readAmountText("1.500", "1.50", "ID")).toEqual({ text: "1.500", value: "1.500" });
  });

  it("reads each part of a sum", () => {
    const sum = (text: string) => readSumText(text, "", "ID");
    expect(sum("50000+20rb").value).toBe("50.000+20.000");
    expect(sum("50.000+").value).toBe("50.000+");
    expect(sum("150.000/3").value).toBe("150.000/3");
    expect(sum("-Rp25.000,00").value).toBe("25.000");
    expect(sum("50.000+1,5")).toEqual({ text: "50.000+1,5", value: null });
  });

  it("removing digits regroups them as before", () => {
    expect(readAmountText("1.50", "1.500", "ID").text).toBe("150");
    expect(readAmountText("1.5", "1.500", "ID").text).toBe("15");
    expect(readAmountText("25.00", "25.000", "ID").text).toBe("2.500");
    expect(readAmountText("", "5", "ID")).toEqual({ text: "", value: "" });
  });

  it("follows the marks of the United States", () => {
    expect(type("25000", "US")).toBe("25,000");
    expect(type("1.5jt", "US")).toBe("1,500,000");
    expect(paste("25,000.00", "US").value).toBe("25,000");
    expect(readAmountText("1,50", "1,500", "US").text).toBe("150");
  });
});
