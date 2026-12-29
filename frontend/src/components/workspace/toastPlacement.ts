import { topOpenDialog } from "./layers";

interface Box {
  top: number;
  bottom: number;
  left: number;
  right: number;
}

interface Size {
  width: number;
  height: number;
}

/** Pixels kept to the viewport's top and bottom edges. */
const EDGE = 16;
/** Pixels kept to a dialog, its footer and its controls. */
const GAP = 8;
/** Pixels between the positions tried. */
const STEP = 4;

const CONTROLS = "a[href], button, input, select, textarea, [role='button']";

/**
 * The top of a centred toast over a dialog: the lowest position clear of the whole dialog, else the lowest clear of
 * its controls, else directly above its footer, which is never covered.
 */
export function toastTop(toast: Size, viewport: Size, over: { dialog: Box; controls: Box[]; footer: Box | null }): number {
  const left = (viewport.width - toast.width) / 2;
  const right = left + toast.width;
  const lowest = viewport.height - EDGE - toast.height;
  const lowestClearOf = (obstacles: Box[]): number | null => {
    const beside = obstacles.filter((box) => box.left < right && box.right > left);
    for (let top = lowest; top >= EDGE; top -= STEP) {
      if (beside.every((box) => top + toast.height + GAP <= box.top || top >= box.bottom + GAP)) return top;
    }
    return null;
  };
  const { dialog, controls, footer } = over;
  const aboveFooter = footer ? Math.max(EDGE, footer.top - GAP - toast.height) : lowest;
  return lowestClearOf([dialog]) ?? lowestClearOf(footer ? [...controls, footer] : controls) ?? aboveFooter;
}

/** The dialog's boxes at rest: its offsets leave out the transform of the entrance animation, rects do not. */
function dialogBoxes(dialog: HTMLDialogElement, host: HTMLElement) {
  const moved = dialog.getBoundingClientRect();
  const shift = dialog.offsetTop - moved.top;
  const boxOf = (element: Element): Box => {
    const rect = element.getBoundingClientRect();
    return { top: rect.top + shift, bottom: rect.bottom + shift, left: rect.left, right: rect.right };
  };
  const body = dialog.querySelector(":scope > .dlg-b");
  const visible = body ? boxOf(body) : null;
  const controls: Box[] = [];
  for (const control of dialog.querySelectorAll(CONTROLS)) {
    if (host.contains(control)) continue;
    const box = boxOf(control);
    if (visible && body?.contains(control)) {
      box.top = Math.max(box.top, visible.top);
      box.bottom = Math.min(box.bottom, visible.bottom);
    }
    if (box.bottom > box.top && box.right > box.left) controls.push(box);
  }
  const footer = dialog.querySelector(":scope > .dlg-f");
  return { dialog: boxOf(dialog), controls, footer: footer ? boxOf(footer) : null };
}

/** Places the toast's host for the dialog it is in; on the page the stylesheet's position applies. */
export function placeToastHost(host: HTMLElement) {
  host.style.top = "";
  host.style.bottom = "";
  const dialog = topOpenDialog();
  if (!dialog || !host.childElementCount) return;
  const rest = host.getBoundingClientRect();
  // The stylesheet's bottom includes the device's safe area, which the usable height must leave out.
  const viewport = { width: window.innerWidth, height: rest.bottom + EDGE };
  host.style.top = `${toastTop(rest, viewport, dialogBoxes(dialog, host))}px`;
  host.style.bottom = "auto";
}
