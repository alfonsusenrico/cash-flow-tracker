import type { ReactNode } from "react";
import { Icon } from "@/components/ui/Icon";

/** A person as a toggle; the check mark says it as well as the fill does. */
export function PersonChip({ pressed, onClick, children }: { pressed: boolean; onClick: () => void; children: ReactNode }) {
  return (
    <button type="button" className="sb-chip" aria-pressed={pressed} onClick={onClick}>
      {pressed && <Icon name="check" className="h-3 w-3" />}
      <span className="sb-chip-name">{children}</span>
    </button>
  );
}
