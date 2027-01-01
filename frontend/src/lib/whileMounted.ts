import { useCallback, useEffect, useRef } from "react";

/**
 * A callback that does nothing once its component is gone. A save can finish after its dialog was closed; without
 * this it would close whatever dialog the owner opened since.
 */
export function useWhileMounted(callback: () => void): { run: () => void; isMounted: () => boolean } {
  const latest = useRef(callback);
  const mounted = useRef(false);
  useEffect(() => {
    latest.current = callback;
  });
  useEffect(() => {
    mounted.current = true;
    return () => {
      mounted.current = false;
    };
  }, []);
  const run = useCallback(() => {
    if (mounted.current) latest.current();
  }, []);
  const isMounted = useCallback(() => mounted.current, []);
  return { run, isMounted };
}
