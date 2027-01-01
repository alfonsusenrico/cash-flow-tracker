"use client";

import { type ButtonHTMLAttributes, createContext, type ReactNode, useCallback, useContext, useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react";
import { useTranslations } from "next-intl";
import { Icon } from "@/components/ui/Icon";
import { changedFields, focusableIn, releaseDialog, syncDialog, useEscapeLayer, useFocusTrap, useScrollLock } from "./layers";

/** Runs a step that drops the open form, asking first when the owner changed something in it. */
const LeaveForm = createContext<(leave: () => void) => void>((leave) => leave());

/** A footer button that leaves the form without saving, such as going back to a list; it asks like closing does. */
export function LeaveFormButton({ onLeave, ...button }: { onLeave: () => void } & Omit<ButtonHTMLAttributes<HTMLButtonElement>, "onClick" | "type">) {
  const leave = useContext(LeaveForm);
  return <button type="button" {...button} onClick={() => leave(onLeave)} />;
}

/** Gives a part of the body, such as a list beside the form, the same question before it drops the form. */
export function LeaveFormScope({ children }: { children: (leave: (step: () => void) => void) => ReactNode }) {
  return <>{children(useContext(LeaveForm))}</>;
}

/**
 * A shell dialog (Lainnya, Bantuan & pintasan, Rincian): the prototype's `.dialog` at `--dw`, a bottom sheet below 768 px.
 * Modal through the native <dialog>; Tab is trapped, Esc and the close button call `onClose`, and the caller
 * returns focus to whatever opened it: the dialog is closed first, so the rest of the page is no longer inert.
 * Esc, the close button and a tap outside ask first when a field was changed; a caller's own "Batal" does not.
 */
export function ShellDialog({
  open,
  onClose,
  title,
  width,
  closeLabel,
  className,
  meta,
  footer,
  focusTitle = false,
  fullHeight = false,
  scrollFocusable = false,
  initialFocus,
  discardable = false,
  savePoint,
  children,
}: {
  open: boolean;
  onClose: () => void;
  title: string;
  width: number;
  closeLabel: string;
  className?: string;
  /** One muted line under the title, such as "Rincian hitungan". */
  meta?: ReactNode;
  /** The footer row with its 1 px top line; actions sit at the right. */
  footer?: ReactNode;
  /**
   * The title takes focus on opening instead of a control, so a phone's soft keyboard does not cover the context
   * (Catat below 768 px, apply-markas-catat D15).
   */
  focusTitle?: boolean;
  /** Below 768 px the whole screen, square and without the grab (Tinjau's item, apply-markas-tinjau D13). */
  fullHeight?: boolean;
  /**
   * The body is a tab stop, so a long body without controls of its own can still be scrolled by keyboard (WCAG
   * 2.1.1; Transaksi's delete confirmation on a short screen).
   */
  scrollFocusable?: boolean;
  /**
   * A selector inside the body that takes focus on opening instead of its first control, such as Tinjau's item
   * heading. Focusing it here, after the body is committed, cannot be overtaken by this effect.
   */
  initialFocus?: string;
  /** What is typed here costs nothing to lose, as in a search or a filter, or is being saved already. */
  discardable?: boolean;
  /** For a form that stays open: when this changes, it was saved or shows another record, so earlier changes are done. */
  savePoint?: string;
  children: ReactNode;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const bodyRef = useRef<HTMLDivElement>(null);
  const titleId = useId();
  const questionId = useId();
  const t = useTranslations("common");
  const fields = useMemo(() => changedFields(), []);
  // What to do once the owner agrees to drop the form.
  const [leaving, setLeaving] = useState<{ step: () => void } | null>(null);
  // A tap outside takes focus away before it asks, so the last field is remembered here.
  const lastField = useRef<HTMLElement | null>(null);
  const keepButton = useRef<HTMLButtonElement>(null);
  const pressedOutside = useRef(true);
  const close = useCallback(() => {
    syncDialog(ref.current, false);
    onClose();
  }, [onClose]);
  const leave = useCallback((step: () => void) => {
    if (discardable || !fields.any()) step();
    else setLeaving({ step });
  }, [discardable, fields]);
  const keep = useCallback(() => {
    setLeaving(null);
    lastField.current?.focus();
  }, []);
  const requestClose = useCallback(() => {
    if (leaving) keep();
    else leave(close);
  }, [close, keep, leave, leaving]);

  useEffect(() => {
    if (leaving) keepButton.current?.focus();
  }, [leaving]);
  useEffect(() => {
    if (open) return;
    setLeaving(null);
    fields.forget();
  }, [fields, open]);
  useEffect(() => fields.forget(), [fields, savePoint]);

  useEffect(() => {
    syncDialog(ref.current, open);
    if (!open) return;
    const body = bodyRef.current;
    if (focusTitle) {
      ref.current?.querySelector<HTMLElement>(".dlg-t h2")?.focus();
      return;
    }
    const chosen = initialFocus ? body?.querySelector<HTMLElement>(initialFocus) : null;
    const first = chosen ?? (body ? focusableIn(body)[0] : undefined);
    (first ?? ref.current?.querySelector<HTMLElement>("button"))?.focus();
    // Only the opening moment decides the first focus; a later selector change must not move focus.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);
  // A layout cleanup runs before React takes the dialog out of the document, so the toast can leave it in time.
  useLayoutEffect(() => {
    const dialog = ref.current;
    return () => releaseDialog(dialog);
  }, []);
  useFocusTrap(ref, open);
  useEscapeLayer(open, requestClose);
  useScrollLock(open);

  return (
    <dialog
      ref={ref}
      className={["shell-dialog", fullHeight && "is-full", className].filter(Boolean).join(" ")}
      style={{ "--dw": `${width}px` } as React.CSSProperties}
      aria-labelledby={titleId}
      onCancel={(event) => {
        event.preventDefault();
        requestClose();
      }}
      // A text selection dragged past the edge ends as a click on the dialog itself, so the press must start there too.
      onPointerDown={(event) => {
        pressedOutside.current = event.target === event.currentTarget;
      }}
      onClick={(event) => {
        if (event.target === event.currentTarget && pressedOutside.current && !leaving) leave(close);
      }}
    >
      {open && (
        <LeaveForm.Provider value={leave}>
          <span className="sheet-grab" aria-hidden="true" />
          <div className="dlg-h">
            <div className="dlg-t">
              <h2 id={titleId} className="t-dtitle" tabIndex={focusTitle ? -1 : undefined}>
                {title}
              </h2>
              {meta && <p className="t-meta">{meta}</p>}
            </div>
            <button type="button" className="ws-icon-btn" aria-label={closeLabel} onClick={() => leave(close)}>
              <Icon name="x" className="h-4 w-4" />
            </button>
          </div>
          <div
            ref={bodyRef}
            className="dlg-b"
            tabIndex={scrollFocusable ? 0 : undefined}
            role={scrollFocusable ? "region" : undefined}
            aria-labelledby={scrollFocusable ? titleId : undefined}
            onFocusCapture={(event) => {
              lastField.current = event.target;
              fields.note(event.target);
            }}
            onChangeCapture={(event) => fields.note(event.target)}
          >
            {children}
          </div>
          {leaving ? (
            <div className="dlg-f dlg-leave" role="alertdialog" aria-labelledby={questionId}>
              <p id={questionId} className="t-strong grow">{t("leaveForm.question")}</p>
              <button ref={keepButton} type="button" className="ws-btn" onClick={keep}>{t("leaveForm.keep")}</button>
              <button
                type="button"
                className="ws-btn ws-btn-quiet c-expense"
                onClick={() => {
                  setLeaving(null);
                  fields.forget();
                  leaving.step();
                }}
              >
                {t("leaveForm.discard")}
              </button>
            </div>
          ) : footer && <div className="dlg-f">{footer}</div>}
        </LeaveForm.Provider>
      )}
    </dialog>
  );
}
