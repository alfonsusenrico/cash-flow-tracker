"use client";

import { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { api, ApiError } from "@/lib/api";
import { queryKeys } from "@/lib/queryKeys";

/** How often a failed session check is repeated while the tab is visible. */
export const SESSION_RETRY_MS = 10_000;

interface SessionResponse {
  ok: boolean;
  user: any;
}

/**
 * `ended` covers a 401 and a session that now belongs to another account: either way nothing cached in this
 * document may be shown again, because the document is about to be replaced.
 */
export type SessionState = "loading" | "unreachable" | "ended" | "ready";

function isSignedOut(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

/** The signed-in user, and what the frame may show while the session check is pending, failing or over. */
export function useSession() {
  const query = useQuery<SessionResponse>({
    queryKey: queryKeys.auth.me,
    queryFn: () => api.get("/auth/me"),
    refetchInterval: ({ state }) => (state.error && !isSignedOut(state.error) ? SESSION_RETRY_MS : false),
  });
  const user = query.data?.user;
  const userId: string | undefined = user?.id;
  const [firstUserId, setFirstUserId] = useState<string>();
  const [signedOutSeen, setSignedOutSeen] = useState(false);

  // React Query replaces a 401 with whatever the next check returns, so the first one is remembered.
  const signedOut = signedOutSeen || isSignedOut(query.error);
  const accountChanged = Boolean(firstUserId && userId && userId !== firstUserId);

  useEffect(() => {
    if (signedOut) setSignedOutSeen(true);
  }, [signedOut]);
  useEffect(() => {
    if (userId) setFirstUserId((current) => current ?? userId);
  }, [userId]);

  // Offline, React Query pauses the check instead of failing it. A failed first load stays "unreachable" while a
  // retry runs, although React Query reports it as pending again.
  const failing = Boolean(query.error) || query.fetchStatus === "paused";
  const failedBefore = failing || query.errorUpdateCount > 0;
  const state: SessionState =
    signedOut || accountChanged ? "ended" : query.data ? "ready" : failedBefore ? "unreachable" : "loading";

  return { user, state, signedOut, accountChanged, connectionLost: state === "ready" && failing, retry: query.refetch };
}
