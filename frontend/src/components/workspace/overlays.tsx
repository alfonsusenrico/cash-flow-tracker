"use client";

import { createContext, type ReactNode, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import { createPortal } from "react-dom";
import { useTranslations } from "next-intl";
import { onOpenDialogsChange, topOpenDialog } from "./layers";
import { placeToastHost } from "./toastPlacement";

/* ---------------------------------------------------------------------------------------------
 * Toast: one polite status message with an optional "Urungkan". It stays 6.5 s and pauses while the
 * pointer or focus is on it, so the undo can always be reached. While a modal dialog is open it lives inside the
 * topmost one, because everything outside that dialog is inert.
 * ------------------------------------------------------------------------------------------- */

export const TOAST_MS = 6500;

/** After this long a toast has been announced; moving its live region must not announce it again. */
const ANNOUNCED_MS = 250;

interface ToastOptions {
  onUndo?: () => void;
  /** The button's label when it reverses something other than the last save; "Urungkan" otherwise. */
  actionLabel?: string;
  /** A line under the text, such as the tags Catat recorded with a capture. */
  detail?: ReactNode;
}

interface ToastMessage extends ToastOptions {
  id: number;
  text: string;
}

interface ToastContextValue {
  showToast: (text: string, options?: ToastOptions) => void;
}

const ToastContext = createContext<ToastContextValue>({ showToast: () => {} });

export function useToast() {
  return useContext(ToastContext);
}

/** One live region outside React's tree, so it can move between dialogs without its content being remounted. */
function createToastHost(): HTMLDivElement {
  const host = document.createElement("div");
  host.className = "toast-layer";
  host.setAttribute("role", "status");
  host.setAttribute("aria-live", "polite");
  // The top layer keeps it clear of a dialog's clipping, and of the transform while the dialog enters.
  host.setAttribute("popover", "manual");
  return host;
}

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toast, setToast] = useState<ToastMessage | null>(null);
  const [paused, setPaused] = useState(false);
  const [host, setHost] = useState<HTMLDivElement | null>(null);
  const counter = useRef(0);
  const shownAt = useRef(0);

  useLayoutEffect(() => {
    const element = createToastHost();
    const moveToTopDialog = () => {
      const parent = topOpenDialog() ?? document.body;
      if (element.parentElement === parent) return;
      const announced = element.childElementCount > 0 && Date.now() - shownAt.current > ANNOUNCED_MS;
      element.setAttribute("aria-live", announced ? "off" : "polite");
      parent.appendChild(element);
      if (typeof element.showPopover === "function") element.showPopover();
      placeToastHost(element);
      // Moving drops hover and focus without an event, which would leave the toast paused for good.
      setPaused(false);
    };
    const replace = () => placeToastHost(element);
    moveToTopDialog();
    setHost(element);
    const unsubscribe = onOpenDialogsChange(moveToTopDialog);
    window.addEventListener("resize", replace);
    return () => {
      unsubscribe();
      window.removeEventListener("resize", replace);
      element.remove();
    };
  }, []);

  useLayoutEffect(() => {
    if (host && toast) placeToastHost(host);
  }, [host, toast]);

  const showToast = useCallback((text: string, options?: ToastOptions) => {
    counter.current += 1;
    shownAt.current = Date.now();
    host?.setAttribute("aria-live", "polite");
    setPaused(false);
    setToast({ id: counter.current, text, onUndo: options?.onUndo, actionLabel: options?.actionLabel, detail: options?.detail });
  }, [host]);

  const value = useMemo(() => ({ showToast }), [showToast]);
  return (
    <ToastContext.Provider value={value}>
      {children}
      {host && createPortal(toast && <Toast key={toast.id} toast={toast} paused={paused} onPause={setPaused} onDone={() => setToast(null)} />, host)}
    </ToastContext.Provider>
  );
}

function Toast({
  toast,
  paused,
  onPause,
  onDone,
}: {
  toast: ToastMessage;
  paused: boolean;
  onPause: (paused: boolean) => void;
  onDone: () => void;
}) {
  const remaining = useRef(TOAST_MS);
  const startedAt = useRef(0);

  useEffect(() => {
    if (paused) return;
    startedAt.current = Date.now();
    const timer = window.setTimeout(onDone, remaining.current);
    return () => {
      window.clearTimeout(timer);
      remaining.current -= Date.now() - startedAt.current;
    };
  }, [paused, onDone]);
  const t = useTranslations("common");

  return (
    <div
      className="ws-toast"
      onMouseEnter={() => onPause(true)}
      onMouseLeave={() => onPause(false)}
      onFocus={() => onPause(true)}
      onBlur={() => onPause(false)}
    >
      {toast.detail ? (
        <span className="toast-body">
          <span>{toast.text}</span>
          {toast.detail}
        </span>
      ) : (
        <span>{toast.text}</span>
      )}
      {toast.onUndo && (
        <button
          type="button"
          onClick={() => {
            toast.onUndo?.();
            onDone();
          }}
        >
          {toast.actionLabel ?? t("undo")}
        </button>
      )}
    </div>
  );
}
