import { act, renderHook } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { useSubmissionIntent } from "./submissionIntent";

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("useSubmissionIntent", () => {
  it("repeats the identifier and the first attempt's time while the request is unchanged", () => {
    vi.useFakeTimers({ now: new Date("2026-11-02T03:00:00Z") });
    const { result, rerender } = renderHook(() => useSubmissionIntent());
    const first = result.current.claim({ amount: 45_000 });
    vi.setSystemTime(new Date("2026-11-02T03:05:00Z"));
    rerender();
    expect(result.current.claim({ amount: 45_000 })).toEqual(first);
    expect(first.startedAt).toBe("2026-11-02T03:00:00.000Z");
  });

  it("starts over when the request changes and after a reset", () => {
    const { result } = renderHook(() => useSubmissionIntent());
    const first = result.current.claim({ amount: 45_000 });
    const changed = result.current.claim({ amount: 54_000 });
    act(() => result.current.reset());
    const next = result.current.claim({ amount: 54_000 });
    expect(new Set([first.retryId, changed.retryId, next.retryId]).size).toBe(3);
  });

  it("makes identifiers the server accepts without a secure context", () => {
    vi.stubGlobal("crypto", { getRandomValues: crypto.getRandomValues.bind(crypto) });
    const { result } = renderHook(() => useSubmissionIntent());
    const { retryId } = result.current.claim({ amount: 1 });
    expect(retryId).toMatch(/^[0-9a-f-]{36}$/);
  });
});
