import { useCallback, useState } from "react";

/** A refused save that points at the field to fix. */
export class FieldError<Field extends string = string> extends Error {
  constructor(public field: Field, message: string) {
    super(message);
  }
}

/**
 * What keeps a form from being saved: a field's problem is shown under that field and takes focus, anything else is
 * shown over the form. `ids` names each field's control.
 */
export function useFormProblem<Field extends string>(ids: Record<Field, string>) {
  const [problem, setProblem] = useState<{ field: Field | null; message: string } | null>(null);
  const show = useCallback((failure: Error, fallback: string, field?: Field) => {
    const at = field ?? (failure instanceof FieldError && failure.field in ids ? (failure.field as Field) : null);
    setProblem({ field: at, message: failure.message || fallback });
    if (at) window.setTimeout(() => document.getElementById(ids[at])?.focus(), 0);
    // `ids` is a constant of the form.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);
  const clear = useCallback(() => setProblem(null), []);
  return {
    of: (field: Field) => (problem?.field === field ? problem.message : undefined),
    form: problem && !problem.field ? problem.message : "",
    show,
    clear,
  };
}
