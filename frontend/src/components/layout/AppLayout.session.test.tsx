import { onlineManager, QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { api, ApiError } from "@/lib/api";
import { queryKeys } from "@/lib/queryKeys";
import AppLayout, { useAppCtx } from "./AppLayout";

vi.mock("next/navigation", () => ({ usePathname: () => "/goals", useRouter: () => ({ push: vi.fn(), refresh: vi.fn() }) }));
vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  api: { get: vi.fn(), post: vi.fn() },
  getDevices: vi.fn().mockResolvedValue({ ok: true, devices: [] }),
}));

const MESSAGE = "Server tidak dapat dihubungi";
const NOTICE = "Server tidak dapat dihubungi. Memeriksa lagi…";
const RETRY_MS = 10_000;

const account = (id: string, name: string) => async () => ({ ok: true, user: { id, name, username: name, currency: "IDR", language: "id" } });
const fails = (status: number) => async () => {
  throw new ApiError(status, "Request failed");
};
const dropped = async () => {
  throw new TypeError("Failed to fetch");
};

let session: () => Promise<unknown>;
let replace: ReturnType<typeof vi.fn>;
let reload: ReturnType<typeof vi.fn>;

function OwnerPage() {
  const { user } = useAppCtx();
  return (
    <>
      <p>Saldo milik {user?.name}</p>
      <input aria-label="Catatan" />
    </>
  );
}

function renderLayout() {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={queryClient}>
      <AppLayout>
        <OwnerPage />
      </AppLayout>
    </QueryClientProvider>,
  );
  // React Query tells its observers on a timer, so the result is on screen only after time has moved.
  const checkSession = () =>
    act(async () => {
      void queryClient.refetchQueries({ queryKey: queryKeys.auth.me });
      await vi.advanceTimersByTimeAsync(50);
    });
  return { checkSession };
}

describe("session check", () => {
  beforeEach(() => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    session = account("owner-a", "Pemilik A");
    replace = vi.fn();
    reload = vi.fn();
    vi.stubGlobal("location", { ...window.location, pathname: "/goals", search: "?tab=utang", replace, reload });
    Object.defineProperty(window, "matchMedia", { configurable: true, value: vi.fn().mockReturnValue({ matches: false }) });
    Object.defineProperty(globalThis, "localStorage", { configurable: true, value: { getItem: () => null, setItem: () => {}, removeItem: () => {} } });
    vi.mocked(api.get).mockImplementation(async (path) => {
      if (path === "/auth/me") return session();
      if (path === "/recurring") return { rules: [] };
      if (path === "/recurring/pending") return { ok: true, rules: [], recent_auto_links: [] };
      return { ok: true };
    });
  });
  afterEach(() => {
    act(() => onlineManager.setOnline(true));
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  it.each([["a 502", fails(502)], ["a dropped connection", dropped]])("keeps the page and its unsaved input through %s", async (_name, failure) => {
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    const { checkSession } = renderLayout();
    const note = await screen.findByRole("textbox", { name: "Catatan" });
    await user.type(note, "belum disimpan");

    session = failure;
    await checkSession();
    expect(screen.getByRole("textbox", { name: "Catatan" })).toBe(note);
    expect(note).toHaveValue("belum disimpan");
    expect(note).toHaveFocus();
    const notice = await screen.findByText(NOTICE);
    expect(notice.closest("[role='status']")).toHaveAttribute("aria-live", "polite");

    session = account("owner-a", "Pemilik A");
    await act(() => vi.advanceTimersByTimeAsync(RETRY_MS));
    expect(screen.queryByText(NOTICE)).not.toBeInTheDocument();
    expect(note).toHaveFocus();
    expect(replace).not.toHaveBeenCalled();
  });

  it("shows the notice while the browser is offline and the check waits", async () => {
    const { checkSession } = renderLayout();
    await screen.findByText("Saldo milik Pemilik A");
    act(() => onlineManager.setOnline(false));
    await checkSession();
    expect(await screen.findByText(NOTICE)).toBeInTheDocument();
    act(() => onlineManager.setOnline(true));
    await waitFor(() => expect(screen.queryByText(NOTICE)).not.toBeInTheDocument());
  });

  it("offers a retry when the first load fails, and opens the page in the same document", async () => {
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime });
    session = fails(502);
    renderLayout();
    expect(await screen.findByRole("heading", { name: MESSAGE })).toBeInTheDocument();
    expect(screen.queryByRole("textbox", { name: "Catatan" })).not.toBeInTheDocument();

    let answer: (value: unknown) => void = () => {};
    session = () => new Promise((resolve) => (answer = resolve));
    await user.click(screen.getByRole("button", { name: "Coba lagi" }));
    // The message stays while the retry runs, so the button keeps focus.
    expect(screen.getByRole("heading", { name: MESSAGE })).toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Memeriksa…" })).toHaveFocus();
    answer(await account("owner-a", "Pemilik A")());
    expect(await screen.findByText("Saldo milik Pemilik A")).toBeInTheDocument();
    expect(reload).not.toHaveBeenCalled();
    expect(replace).not.toHaveBeenCalled();
  });

  it("opens the page by itself once a failed first load recovers", async () => {
    session = dropped;
    renderLayout();
    await screen.findByRole("heading", { name: MESSAGE });
    session = account("owner-a", "Pemilik A");
    await act(() => vi.advanceTimersByTimeAsync(RETRY_MS));
    expect(await screen.findByText("Saldo milik Pemilik A")).toBeInTheDocument();
  });

  it("removes the page on a 401 and keeps it removed when the connection then drops", async () => {
    const { checkSession } = renderLayout();
    await screen.findByText("Saldo milik Pemilik A");
    session = fails(401);
    await checkSession();
    expect(screen.queryByText(/Saldo milik/)).not.toBeInTheDocument();
    expect(replace).toHaveBeenCalledWith(`/auth/login?next=${encodeURIComponent("/goals?tab=utang")}`);

    session = dropped;
    await checkSession();
    expect(screen.queryByText(/Saldo milik/)).not.toBeInTheDocument();
    expect(screen.queryByText(MESSAGE)).not.toBeInTheDocument();
    expect(replace).toHaveBeenCalledTimes(1);
  });

  it("goes to sign-in when the first check answers 401", async () => {
    session = fails(401);
    renderLayout();
    await waitFor(() => expect(replace).toHaveBeenCalledTimes(1));
    expect(screen.queryByRole("heading", { name: MESSAGE })).not.toBeInTheDocument();
  });

  it("removes the page and reloads when the session belongs to another account", async () => {
    const { checkSession } = renderLayout();
    await screen.findByText("Saldo milik Pemilik A");
    session = account("owner-b", "Pemilik B");
    await checkSession();
    expect(screen.queryByText(/Saldo milik/)).not.toBeInTheDocument();
    expect(reload).toHaveBeenCalledTimes(1);
  });
});
