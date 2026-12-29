"use client";

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useToast } from "@/components/workspace/overlays";
import { ApiError } from "@/lib/api";
import { queryKeys } from "@/lib/queryKeys";
import { getBill, saveBill, type SplitBill } from "@/lib/splitBills";

export type BillChange = (bill: SplitBill) => SplitBill;
export type SaveState = "saved" | "saving" | "failed" | "outdated";

/** Taps that follow each other closely are saved together. */
const SAVE_DELAY = 250;

export function errorCode(error: unknown): string | undefined {
  return error instanceof ApiError && typeof error.detail === "object" ? error.detail.code : undefined;
}

/**
 * One bill that saves itself (split-bill D9). Changes are kept as steps on top of the stored bill until the server
 * has them, and every request that writes the bill runs after the one before it. So a tap during a save or while the
 * photos are read is not lost: it is applied to the newer copy.
 */
export function useBillEditor(id: string) {
  const client = useQueryClient();
  const { showToast } = useToast();
  const key = useMemo(() => queryKeys.splitBills.detail(id), [id]);
  const query = useQuery({
    queryKey: key,
    queryFn: async () => {
      const fresh = await getBill(id);
      const known = client.getQueryData<SplitBill>(key);
      // A slow answer must not replace what a save returned meanwhile.
      return known && known.version > fresh.version ? known : fresh;
    },
  });
  const [changes, setChanges] = useState<BillChange[]>([]);
  const waiting = useRef<BillChange[]>([]);
  const [state, setState] = useState<SaveState>("saved");
  const blocked = useRef(false);
  const queue = useRef<Promise<unknown>>(Promise.resolve());
  const timer = useRef<number>();

  const keep = useCallback((next: BillChange[]) => {
    waiting.current = next;
    setChanges(next);
  }, []);
  const store = useCallback((bill: SplitBill) => {
    client.setQueryData(key, bill);
    void client.invalidateQueries({ queryKey: queryKeys.splitBills.list });
    void client.invalidateQueries({ queryKey: queryKeys.splitBills.people });
  }, [client, key]);

  /** Run after everything already queued; a failure does not stop what follows. */
  const enqueue = useCallback(<T,>(task: () => Promise<T>): Promise<T> => {
    const result = queue.current.then(task, task);
    queue.current = result.catch(() => undefined);
    return result;
  }, []);

  const save = useCallback(async () => {
    const sent = waiting.current;
    const stored = client.getQueryData<SplitBill>(key);
    if (!sent.length || !stored || blocked.current) return;
    setState("saving");
    try {
      store(await saveBill(sent.reduce((bill, change) => change(bill), stored)));
      keep(waiting.current.slice(sent.length));
      setState("saved");
    } catch (error) {
      if (errorCode(error) === "split_bill_changed") {
        blocked.current = true;
        setState("outdated");
      } else if (error instanceof ApiError && error.status < 500) {
        // The server refused the change itself, so sending it again cannot help.
        keep([]);
        setState("saved");
        showToast(error.message);
      } else {
        setState("failed");
      }
    }
  }, [client, keep, key, showToast, store]);

  const flush = useCallback(() => {
    window.clearTimeout(timer.current);
    return enqueue(save);
  }, [enqueue, save]);

  const change = useCallback((step: BillChange) => {
    keep([...waiting.current, step]);
    window.clearTimeout(timer.current);
    timer.current = window.setTimeout(flush, SAVE_DELAY);
  }, [flush, keep]);

  /** A request other than a save that returns the bill, such as reading the photos. */
  const run = useCallback(async (request: () => Promise<SplitBill>) => {
    void flush();
    const bill = await enqueue(async () => {
      const answer = await request();
      store(answer);
      return answer;
    });
    void flush();
    return bill;
  }, [enqueue, flush, store]);

  const reload = useCallback(async () => {
    keep([]);
    blocked.current = false;
    await query.refetch();
    setState("saved");
  }, [keep, query]);

  // Leaving the bill sends what was not saved yet.
  useEffect(() => () => void flush(), [flush]);

  const bill = useMemo(
    () => (query.data ? changes.reduce((current, step) => step(current), query.data) : undefined),
    [query.data, changes],
  );
  return { query, bill, change, run, reload, retry: flush, state, settled: changes.length === 0 && state === "saved" };
}

export type BillEditorState = ReturnType<typeof useBillEditor>;
