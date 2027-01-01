"use client";

import { type RefObject, useEffect, useLayoutEffect, useRef, useState } from "react";

/**
 * Esc closes the top-most open layer (popover, menu, explanation, sheet or drawer). Each open layer
 * registers here; the shortcut provider asks the stack to close the last one.
 */
const escapeStack: { close: () => void }[] = [];

export function useEscapeLayer(open: boolean, onClose: () => void) {
  const closeRef = useRef(onClose);
  useLayoutEffect(() => {
    closeRef.current = onClose;
  }, [onClose]);
  useEffect(() => {
    if (!open) return;
    const entry = { close: () => closeRef.current() };
    escapeStack.push(entry);
    return () => {
      const index = escapeStack.indexOf(entry);
      if (index >= 0) escapeStack.splice(index, 1);
    };
  }, [open]);
}

/** Closes the top-most layer; false when nothing was open. */
export function closeTopLayer(): boolean {
  const top = escapeStack[escapeStack.length - 1];
  if (!top) return false;
  top.close();
  return true;
}

/** Calls onOutside for a pointer press outside every given element while open. */
export function useOutsidePress(refs: RefObject<HTMLElement | null>[], open: boolean, onOutside: () => void) {
  const callback = useRef(onOutside);
  useLayoutEffect(() => {
    callback.current = onOutside;
  }, [onOutside]);
  useEffect(() => {
    if (!open) return;
    const handler = (event: PointerEvent | MouseEvent) => {
      const target = event.target as Node | null;
      if (target && refs.some((ref) => ref.current?.contains(target))) return;
      callback.current();
    };
    document.addEventListener("pointerdown", handler);
    return () => document.removeEventListener("pointerdown", handler);
  }, [open, refs]);
}

const FOCUSABLE =
  'a[href], button:not([disabled]), input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';

export function focusableIn(container: HTMLElement): HTMLElement[] {
  return Array.from(container.querySelectorAll<HTMLElement>(FOCUSABLE)).filter((element) => !element.hasAttribute("inert"));
}

/** Keeps Tab and Shift+Tab inside the container while active (modal sheets, dialogs, drawers). */
export function useFocusTrap(ref: RefObject<HTMLElement | null>, active: boolean) {
  useEffect(() => {
    if (!active) return;
    const handler = (event: KeyboardEvent) => {
      const container = ref.current;
      if (event.key !== "Tab" || !container) return;
      // A dialog opened from inside this layer is portalled after it; only the topmost owns Tab.
      const modals = document.querySelectorAll('[role="dialog"][aria-modal="true"]');
      const top = modals[modals.length - 1];
      if (top && top !== container && !container.contains(top)) return;
      const items = focusableIn(container);
      if (!items.length) {
        event.preventDefault();
        container.focus();
        return;
      }
      const first = items[0];
      const last = items[items.length - 1];
      const current = document.activeElement;
      if (event.shiftKey && (current === first || !container.contains(current))) {
        event.preventDefault();
        last.focus();
      } else if (!event.shiftKey && (current === last || !container.contains(current))) {
        event.preventDefault();
        first.focus();
      }
    };
    document.addEventListener("keydown", handler);
    return () => document.removeEventListener("keydown", handler);
  }, [ref, active]);
}

/**
 * Stops the page scrolling behind a dialog or sheet; returns the release. The root element is locked, not
 * the body: with `overflow-x: clip` on the root, a hidden body becomes its own clipping box, so the page
 * still scrolls and the sticky sidebar loses its place.
 */
export function lockPageScroll(): () => void {
  const root = document.documentElement;
  const previous = root.style.overflow;
  root.style.overflow = "hidden";
  return () => {
    root.style.overflow = previous;
  };
}

/** Locks page scrolling behind a sheet or dialog while active. */
export function useScrollLock(active: boolean) {
  useEffect(() => {
    if (!active) return;
    return lockPageScroll();
  }, [active]);
}

type FormControl = HTMLInputElement | HTMLSelectElement | HTMLTextAreaElement;
const valueOf = (control: FormControl) => (control instanceof HTMLInputElement && control.type === "checkbox" ? String(control.checked) : control.value);

/**
 * Which fields of a form hold something else than when the owner first reached them. Values are compared rather than
 * counted, so a form that was saved and went away, or a value typed and restored, does not count.
 */
export function changedFields() {
  const first = new Map<FormControl, string>();
  return {
    /** Keeps a field's value the first time the owner reaches it; a change without focus falls back to its default. */
    note(target: EventTarget) {
      if (!(target instanceof HTMLInputElement || target instanceof HTMLSelectElement || target instanceof HTMLTextAreaElement)) return;
      if (target.type === "search" || first.has(target)) return;
      first.set(target, valueOf(target));
    },
    any: () => [...first].some(([control, value]) => control.isConnected && valueOf(control) !== value),
    forget: () => first.clear(),
  };
}

/** Below 768 px the phone shell and the phone page layouts apply (apply-markas-shell D2). */
export const PHONE_QUERY = "(max-width: 767px)";

export function useMediaQuery(query: string): boolean {
  const [matches, setMatches] = useState(false);
  useEffect(() => {
    if (typeof window.matchMedia !== "function") return;
    const list = window.matchMedia(query);
    setMatches(list.matches);
    if (typeof list.addEventListener !== "function") return;
    const listener = (event: MediaQueryListEvent) => setMatches(event.matches);
    list.addEventListener("change", listener);
    return () => list.removeEventListener("change", listener);
  }, [query]);
  return matches;
}

/**
 * Closes the native <dialog> around an element at once. A modal dialog makes the rest of the page inert, so a
 * layer that opens from inside it (Lainnya › Notifikasi) can only take focus once the dialog is closed.
 */
export function closeEnclosingDialog(element: Element) {
  syncDialog(element.closest("dialog"), false);
}

/**
 * Open modal dialogs, the topmost last. A modal dialog makes everything outside its own subtree inert, so a layer
 * that must stay usable over any dialog (the toast) has to live inside the topmost one.
 */
const openDialogs: HTMLDialogElement[] = [];
const dialogListeners = new Set<() => void>();

export function topOpenDialog(): HTMLDialogElement | null {
  return openDialogs[openDialogs.length - 1] ?? null;
}

/** Calls the listener at once whenever a modal dialog opens or closes; returns the unsubscribe. */
export function onOpenDialogsChange(listener: () => void): () => void {
  dialogListeners.add(listener);
  return () => void dialogListeners.delete(listener);
}

function trackDialog(dialog: HTMLDialogElement) {
  if (openDialogs.includes(dialog)) return;
  openDialogs.push(dialog);
  dialog.addEventListener("close", releaseIfClosed);
  dialogListeners.forEach((listener) => listener());
}

/** Takes a dialog that closed, or is about to leave the document, out of the open ones. */
export function releaseDialog(dialog: HTMLDialogElement | null) {
  const index = dialog ? openDialogs.indexOf(dialog) : -1;
  if (!dialog || index < 0) return;
  openDialogs.splice(index, 1);
  dialog.removeEventListener("close", releaseIfClosed);
  dialogListeners.forEach((listener) => listener());
}

/** The browser can close a dialog itself (a second Escape). The event is queued, so the dialog may be open again. */
function releaseIfClosed(event: Event) {
  const dialog = event.currentTarget as HTMLDialogElement;
  if (!dialog.hasAttribute("open")) releaseDialog(dialog);
}

/** Opens a native <dialog> modally where supported; jsdom lacks showModal, so it falls back to `open`. */
export function syncDialog(dialog: HTMLDialogElement | null, open: boolean) {
  if (!dialog) return;
  const isOpen = dialog.hasAttribute("open");
  if (open && !isOpen) {
    if (typeof dialog.showModal === "function") dialog.showModal();
    else dialog.setAttribute("open", "");
  } else if (!open && isOpen) {
    if (typeof dialog.close === "function") dialog.close();
    else dialog.removeAttribute("open");
  }
  if (open) trackDialog(dialog);
  else releaseDialog(dialog);
}

/**
 * Remembers what had focus when a layer opened and gives it back when the layer closes or unmounts, falling back to
 * the main region when the opener is gone (a phone tab hidden at desktop width, a removed row).
 */
export function useReturnFocus(open: boolean) {
  useLayoutEffect(() => {
    if (!open) return;
    const opener = document.activeElement instanceof HTMLElement ? document.activeElement : null;
    return () => {
      window.setTimeout(() => {
        // A layer opened as this one closed (Rencana jatuh tempo › Kelola rencana) keeps its focus.
        if (document.activeElement?.closest("dialog[open], [role='dialog']")) return;
        // A hidden opener cannot take focus, so the main region does.
        if (opener?.isConnected) opener.focus();
        if (document.activeElement !== opener) document.getElementById("main")?.focus();
      }, 0);
    };
  }, [open]);
}
