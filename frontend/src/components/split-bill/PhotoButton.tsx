"use client";

import { useRef } from "react";
import { Icon } from "@/components/ui/Icon";
import { cn } from "@/lib/utils";
import { PHOTO_TYPES } from "@/lib/splitBills";

/** Opens the camera or the gallery; choosing is enough, there is no upload step. */
export function PhotoButton({ label, onPhotos, primary = false, disabled }: {
  label: string;
  onPhotos: (photos: File[]) => void;
  primary?: boolean;
  disabled?: boolean;
}) {
  const input = useRef<HTMLInputElement>(null);
  return (
    <>
      <button type="button" className={cn("ws-btn", primary && "ws-btn-ink")} disabled={disabled} onClick={() => input.current?.click()}>
        <Icon name={primary ? "receipt" : "plus"} className="h-4 w-4" />
        {label}
      </button>
      <input
        ref={input}
        type="file"
        accept={PHOTO_TYPES}
        multiple
        hidden
        aria-label={label}
        onChange={(event) => {
          const photos = Array.from(event.target.files ?? []);
          // The same photo can be chosen again after a failure.
          event.target.value = "";
          if (photos.length) onPhotos(photos);
        }}
      />
    </>
  );
}
