import { act, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { useState } from "react";
import { TOAST_MS, ToastProvider, useToast } from "./overlays";
import { ShellDialog } from "./ShellDialog";
import { toastTop } from "./toastPlacement";

function ToastTrigger({ onUndo }: { onUndo?: () => void }) {
  const { showToast } = useToast();
  return (
    <button type="button" onClick={() => showToast("Transaksi dihapus", onUndo ? { onUndo } : undefined)}>
      Hapus transaksi
    </button>
  );
}

function showToastNow(onUndo?: () => void) {
  render(
    <ToastProvider>
      <ToastTrigger onUndo={onUndo} />
    </ToastProvider>,
  );
  fireEvent.click(screen.getByRole("button", { name: "Hapus transaksi" }));
  return screen.getByText("Transaksi dihapus").closest(".ws-toast") as HTMLElement;
}

describe("Toast", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("speaks through a polite status region and leaves after 6.5 s", () => {
    showToastNow();
    expect(TOAST_MS).toBe(6500);
    const region = screen.getByRole("status");
    expect(region).toHaveAttribute("aria-live", "polite");
    expect(region).toHaveTextContent("Transaksi dihapus");

    act(() => vi.advanceTimersByTime(6499));
    expect(screen.getByText("Transaksi dihapus")).toBeInTheDocument();
    act(() => vi.advanceTimersByTime(1));
    expect(screen.queryByText("Transaksi dihapus")).not.toBeInTheDocument();
    expect(screen.getByRole("status")).toBeEmptyDOMElement();
  });

  it("pauses while hovered and resumes with the time that was left", () => {
    const toast = showToastNow();
    act(() => vi.advanceTimersByTime(4000));
    fireEvent.mouseEnter(toast);
    act(() => vi.advanceTimersByTime(20_000));
    expect(screen.getByText("Transaksi dihapus")).toBeInTheDocument();
    fireEvent.mouseLeave(toast);
    act(() => vi.advanceTimersByTime(2499));
    expect(screen.getByText("Transaksi dihapus")).toBeInTheDocument();
    act(() => vi.advanceTimersByTime(1));
    expect(screen.queryByText("Transaksi dihapus")).not.toBeInTheDocument();
  });

  it("pauses while focus is inside so Urungkan stays reachable", () => {
    showToastNow(() => {});
    const undo = screen.getByRole("button", { name: "Urungkan" });
    act(() => undo.focus());
    act(() => vi.advanceTimersByTime(20_000));
    expect(undo).toBeInTheDocument();
    act(() => undo.blur());
    act(() => vi.advanceTimersByTime(TOAST_MS));
    expect(screen.queryByRole("button", { name: "Urungkan" })).not.toBeInTheDocument();
  });

  it("calls the undo callback once and closes", () => {
    const onUndo = vi.fn();
    showToastNow(onUndo);
    fireEvent.click(screen.getByRole("button", { name: "Urungkan" }));
    expect(onUndo).toHaveBeenCalledOnce();
    expect(screen.queryByText("Transaksi dihapus")).not.toBeInTheDocument();
  });

  it("shows no Urungkan without a callback", () => {
    showToastNow();
    expect(screen.queryByRole("button", { name: "Urungkan" })).not.toBeInTheDocument();
  });

  it("replaces the previous message and restarts the timer", () => {
    showToastNow();
    act(() => vi.advanceTimersByTime(5000));
    fireEvent.click(screen.getByRole("button", { name: "Hapus transaksi" }));
    act(() => vi.advanceTimersByTime(5000));
    expect(screen.getAllByText("Transaksi dihapus")).toHaveLength(1);
    act(() => vi.advanceTimersByTime(1500));
    expect(screen.queryByText("Transaksi dihapus")).not.toBeInTheDocument();
  });
});

/** A page button and up to two nested dialogs, each able to show a toast; the first can also be unmounted. */
function DialogPage({ onUndo }: { onUndo: () => void }) {
  const { showToast } = useToast();
  const [first, setFirst] = useState(false);
  const [mounted, setMounted] = useState(true);
  const [second, setSecond] = useState(false);
  const show = () => showToast("Jawaban disimpan", { onUndo });
  return (
    <>
      <button type="button" onClick={show}>Simpan di halaman</button>
      <button type="button" onClick={() => setFirst(true)}>Buka pertama</button>
      {mounted && (
        <ShellDialog open={first} onClose={() => setFirst(false)} title="Pertama" width={480} closeLabel="Tutup pertama">
          <button type="button" onClick={show}>Simpan</button>
          <button type="button" onClick={() => setSecond(true)}>Buka kedua</button>
          <button type="button" onClick={() => { show(); setMounted(false); }}>Simpan dan lepas</button>
          <button type="button" onClick={() => setMounted(false)}>Lepas</button>
        </ShellDialog>
      )}
      <ShellDialog open={second} onClose={() => setSecond(false)} title="Kedua" width={480} closeLabel="Tutup kedua">
        <p>Isi kedua</p>
      </ShellDialog>
    </>
  );
}

describe("Toast over dialogs", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  const press = (name: string) => fireEvent.click(screen.getByRole("button", { name }));
  const wait = (ms: number) => act(() => vi.advanceTimersByTime(ms));
  const dialogOf = (element: Element) => element.closest("dialog")?.querySelector("h2")?.textContent ?? null;
  const undoButton = () => screen.getByRole("button", { name: "Urungkan" });

  function openPage() {
    const onUndo = vi.fn();
    const view = render(<ToastProvider><DialogPage onUndo={onUndo} /></ToastProvider>);
    return { ...view, onUndo };
  }

  it("belongs to the open dialog, so it is not inert, and its action works there", () => {
    const { onUndo } = openPage();
    press("Buka pertama");
    press("Simpan");
    expect(dialogOf(undoButton())).toBe("Pertama");
    press("Urungkan");
    expect(onUndo).toHaveBeenCalledOnce();
    expect(screen.getByRole("dialog", { name: "Pertama" })).toBeInTheDocument();
  });

  it("follows the topmost dialog through nesting and back to the page", () => {
    openPage();
    press("Simpan di halaman");
    expect(dialogOf(undoButton())).toBeNull();
    press("Buka pertama");
    expect(dialogOf(undoButton())).toBe("Pertama");
    press("Buka kedua");
    expect(dialogOf(undoButton())).toBe("Kedua");
    press("Tutup kedua");
    expect(dialogOf(undoButton())).toBe("Pertama");
    press("Tutup pertama");
    expect(dialogOf(undoButton())).toBeNull();
  });

  it("keeps the undo for the time that was left when its dialog closes", () => {
    const { onUndo } = openPage();
    press("Buka pertama");
    press("Simpan");
    wait(3000);
    press("Tutup pertama");
    wait(TOAST_MS - 3000 - 1);
    expect(undoButton()).toBeInTheDocument();
    press("Urungkan");
    expect(onUndo).toHaveBeenCalledOnce();
  });

  it("survives a dialog that is removed without being closed", () => {
    const { onUndo } = openPage();
    press("Buka pertama");
    press("Simpan");
    wait(1000);
    press("Lepas");
    expect(screen.queryByRole("dialog")).not.toBeInTheDocument();
    expect(undoButton()).toBeInTheDocument();
    press("Urungkan");
    expect(onUndo).toHaveBeenCalledOnce();
  });

  it("leaves on time after moving, although focus or the pointer had paused it", () => {
    openPage();
    press("Buka pertama");
    press("Simpan");
    act(() => undoButton().focus());
    fireEvent.mouseEnter(undoButton().closest(".ws-toast")!);
    wait(20_000);
    press("Tutup pertama");
    expect(undoButton()).toBeInTheDocument();
    wait(TOAST_MS);
    expect(screen.queryByRole("button", { name: "Urungkan" })).not.toBeInTheDocument();
  });

  it("is silent when moved after its announcement, and polite for the next toast", () => {
    openPage();
    const region = () => screen.getByRole("status");
    press("Buka pertama");
    press("Simpan");
    expect(region()).toHaveAttribute("aria-live", "polite");
    wait(1000);
    press("Tutup pertama");
    expect(region()).toHaveTextContent("Jawaban disimpan");
    expect(region()).toHaveAttribute("aria-live", "off");
    press("Simpan di halaman");
    expect(region()).toHaveAttribute("aria-live", "polite");
  });

  it("stays polite when it appears just as its dialog goes away", () => {
    openPage();
    press("Buka pertama");
    press("Simpan dan lepas");
    expect(undoButton()).toBeInTheDocument();
    expect(screen.getByRole("status")).toHaveAttribute("aria-live", "polite");
  });

  it("keeps one region, waiting in the open dialog before any toast, and removes it with the provider", () => {
    const { unmount } = openPage();
    press("Buka pertama");
    expect(screen.getAllByRole("status")).toHaveLength(1);
    expect(dialogOf(screen.getByRole("status"))).toBe("Pertama");
    unmount();
    expect(document.querySelector("[role='status']")).toBeNull();
  });
});

describe("toastTop", () => {
  const viewport = { width: 390, height: 844 };
  const toast = { width: 358, height: 56 };
  const box = (top: number, bottom: number, left = 0, right = 390) => ({ top, bottom, left, right });
  const clear = (top: number, other: { top: number; bottom: number }) => top + toast.height <= other.top || top >= other.bottom;

  it("sits at the bottom edge when a centred dialog leaves room under it", () => {
    expect(toastTop(toast, { width: 1440, height: 900 }, { dialog: box(300, 600, 440, 1000), controls: [], footer: null })).toBe(900 - 16 - 56);
  });

  it("goes above a bottom sheet, clear of its footer", () => {
    const dialog = box(300, 844);
    const top = toastTop(toast, viewport, { dialog, controls: [box(780, 820)], footer: box(760, 844) });
    expect(clear(top, dialog)).toBe(true);
  });

  it("uses the lowest band without controls when the dialog fills the screen", () => {
    const controls = [box(200, 260), box(270, 330), box(780, 820)];
    const footer = box(768, 844);
    const top = toastTop(toast, viewport, { dialog: box(0, 844), controls, footer });
    for (const other of [...controls, footer]) expect(clear(top, other)).toBe(true);
    expect(top).toBeGreaterThan(330);
  });

  it("covers body controls, never the footer, when there is no free band", () => {
    const footer = box(768, 844);
    const controls = Array.from({ length: 19 }, (_, index) => box(index * 40, index * 40 + 36));
    const top = toastTop(toast, viewport, { dialog: box(0, 844), controls, footer });
    expect(clear(top, footer)).toBe(true);
    expect(top).toBeGreaterThan(600);
  });
});
