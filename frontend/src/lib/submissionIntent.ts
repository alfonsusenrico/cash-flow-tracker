import { useCallback, useRef } from "react";
import { newReplyId } from "@/lib/review";

export interface SubmissionIntent {
  /** Sent as `idempotency_key`; the server returns the first result for a repeat (fix-money-integrity D9). */
  retryId: string;
  /** When this request was first tried; a form without its own time field sends it instead of "now". */
  startedAt: string;
}

/**
 * One retry identifier per submission. `claim` returns the same identifier and time while the request stays the
 * same, so saving again after a lost response repeats the request exactly; a changed request gets a new one.
 * Call `reset` when a save succeeds or the form is opened again.
 */
export function useSubmissionIntent() {
  const current = useRef<(SubmissionIntent & { request: string }) | null>(null);

  const claim = useCallback((request: object): SubmissionIntent => {
    const serialized = JSON.stringify(request);
    if (current.current?.request !== serialized) {
      current.current = { request: serialized, retryId: newReplyId(), startedAt: new Date().toISOString() };
    }
    return { retryId: current.current.retryId, startedAt: current.current.startedAt };
  }, []);

  const reset = useCallback(() => {
    current.current = null;
  }, []);

  return { claim, reset };
}
