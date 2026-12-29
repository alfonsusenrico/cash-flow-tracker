"use client";

import { Suspense } from "react";
import { SplitBillView } from "@/components/split-bill/SplitBillView";

export default function SplitBillPage() {
  return (
    <Suspense fallback={null}>
      <SplitBillView />
    </Suspense>
  );
}
