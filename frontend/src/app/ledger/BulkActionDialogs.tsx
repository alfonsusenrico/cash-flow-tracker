"use client";

import { useMemo, useState, type FormEvent } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { api } from "@/lib/api";
import { queryKeys } from "@/lib/queryKeys";
import type { UndoFields } from "@/lib/reviewUndo";
import type { TagChoice } from "@/lib/tags";
import { bucketName } from "@/components/transactions/rows";
import { TagPicker } from "@/components/transactions/TagPicker";
import type { LedgerRow } from "@/components/transactions/types";
import { ShellDialog } from "@/components/workspace/ShellDialog";

interface CategoryOption {
  id: string;
  name: string;
  kind: string;
  is_archived?: boolean;
  system_key?: string | null;
}

export interface BulkMutationResult extends UndoFields {
  ok: boolean;
  action: string;
  updated_count: number;
}

const PILLARS = ["need", "want", "culture", "unexpected", "saving"] as const;

export function BulkCategoryDialog({
  open,
  selected,
  categories,
  onApplied,
  onClose,
}: {
  open: boolean;
  selected: LedgerRow[];
  categories: CategoryOption[];
  onApplied: (result: BulkMutationResult) => void;
  onClose: () => void;
}) {
  const t = useTranslations();
  const [categoryId, setCategoryId] = useState("");
  const [pillar, setPillar] = useState("");
  const [error, setError] = useState("");

  const hasMovement = selected.some((row) => Boolean(row.movement_id));
  const kinds = useMemo(() => new Set(selected.map((row) => row.type)), [selected]);
  const singleKind = kinds.size === 1 ? [...kinds][0] : null;
  const eligibleCategories = useMemo(() => {
    if (!singleKind) return [];
    return categories.filter(
      (cat) => !cat.is_archived && cat.kind === singleKind && cat.system_key !== "internal_movement",
    );
  }, [categories, singleKind]);

  const blockedReason = hasMovement
    ? t("transactions.bulk.movementNotAllowed")
    : !singleKind
      ? t("transactions.bulk.mixedKindsError")
      : "";

  const handleClose = () => {
    setCategoryId("");
    setPillar("");
    setError("");
    onClose();
  };

  const mutation = useMutation({
    mutationFn: () =>
      api.post<BulkMutationResult>("/transactions/bulk", {
        action: "set_category",
        transaction_ids: selected.map((row) => row.id),
        category_id: categoryId,
        ...(singleKind === "expense" && pillar ? { kakeibo_type: pillar } : {}),
      }),
    onSuccess: (result) => {
      onApplied(result);
      handleClose();
    },
    onError: (err: unknown) => {
      setError(err instanceof Error && err.message ? err.message : t("transactions.bulk.failed"));
    },
  });

  const onSubmit = (event: FormEvent) => {
    event.preventDefault();
    if (blockedReason || !categoryId || mutation.isPending) return;
    setError("");
    mutation.mutate();
  };

  return (
    <ShellDialog
      open={open}
      onClose={handleClose}
      title={t("transactions.bulk.categoryTitle")}
      width={480}
      closeLabel={t("transactions.bulk.categoryClose")}
      footer={
        <>
          <button type="button" className="ws-btn" onClick={handleClose} disabled={mutation.isPending}>
            {t("transactions.bulk.cancel")}
          </button>
          <button
            type="submit"
            form="bulk-category-form"
            className="ws-btn ws-btn-accent"
            disabled={Boolean(blockedReason) || !categoryId || mutation.isPending}
          >
            {mutation.isPending ? t("transactions.bulk.saving") : t("transactions.bulk.apply")}
          </button>
        </>
      }
    >
      <form id="bulk-category-form" onSubmit={onSubmit} className="form-stack">
        {blockedReason ? (
          <p role="alert" className="err">
            {blockedReason}
          </p>
        ) : (
          <>
            <div className="field">
              <label htmlFor="bulk-category-select" className="flabel">
                {t("transactions.bulk.categoryField")}
              </label>
              <select
                id="bulk-category-select"
                className="field-control"
                value={categoryId}
                onChange={(event) => {
                  setCategoryId(event.target.value);
                  setError("");
                }}
              >
                <option value="">{t("transactions.bulk.categoryPlaceholder")}</option>
                {eligibleCategories.map((cat) => (
                  <option key={cat.id} value={cat.id}>
                    {cat.name}
                  </option>
                ))}
              </select>
            </div>
            {singleKind === "expense" && (
              <div className="field">
                <label htmlFor="bulk-pillar-select" className="flabel">
                  {t("transactions.bulk.pillarField")}
                </label>
                <select
                  id="bulk-pillar-select"
                  className="field-control"
                  value={pillar}
                  onChange={(event) => setPillar(event.target.value)}
                >
                  <option value="">{t("transactions.bulk.pillarFollow")}</option>
                  {PILLARS.map((key) => (
                    <option key={key} value={key}>
                      {bucketName(t, key)}
                    </option>
                  ))}
                </select>
              </div>
            )}
          </>
        )}
        {error && (
          <p role="alert" className="err">
            {error}
          </p>
        )}
      </form>
    </ShellDialog>
  );
}

export function BulkTagsDialog({
  mode,
  selected,
  onApplied,
  onClose,
}: {
  mode: "add" | "remove" | null;
  selected: LedgerRow[];
  onApplied: (mode: "add" | "remove", result: BulkMutationResult) => void;
  onClose: () => void;
}) {
  const t = useTranslations("transactions.bulk");
  const queryClient = useQueryClient();
  const [chosen, setChosen] = useState<TagChoice[]>([]);
  const [error, setError] = useState("");

  const open = mode !== null;
  const isAdd = mode === "add";
  const hasMovement = selected.some((row) => Boolean(row.movement_id));

  const handleClose = () => {
    setChosen([]);
    setError("");
    onClose();
  };

  const mutation = useMutation({
    mutationFn: () => {
      const tagIds = chosen.map((item) => item.id).filter((id): id is string => Boolean(id));
      const newTags = chosen.filter((item) => !item.id).map((item) => item.name);
      if (isAdd) {
        return api.post<BulkMutationResult>("/transactions/bulk", {
          action: "add_tags",
          transaction_ids: selected.map((row) => row.id),
          ...(tagIds.length ? { tag_ids: tagIds } : {}),
          ...(newTags.length ? { new_tags: newTags } : {}),
        });
      }
      return api.post<BulkMutationResult>("/transactions/bulk", {
        action: "remove_tags",
        transaction_ids: selected.map((row) => row.id),
        tag_ids: tagIds,
      });
    },
    onSuccess: (result) => {
      queryClient.invalidateQueries({ queryKey: queryKeys.tags.all });
      if (mode) onApplied(mode, result);
      handleClose();
    },
    onError: (err: unknown) => {
      setError(err instanceof Error && err.message ? err.message : t("failed"));
    },
  });

  const onSubmit = (event: FormEvent) => {
    event.preventDefault();
    if (!mode || hasMovement || mutation.isPending) return;
    if (chosen.length === 0) {
      setError(isAdd ? t("addTagsEmpty") : t("removeTagsEmpty"));
      return;
    }
    setError("");
    mutation.mutate();
  };

  return (
    <ShellDialog
      open={open}
      onClose={handleClose}
      title={isAdd ? t("addTagsTitle") : t("removeTagsTitle")}
      width={480}
      closeLabel={isAdd ? t("addTagsClose") : t("removeTagsClose")}
      footer={
        <>
          <button type="button" className="ws-btn" onClick={handleClose} disabled={mutation.isPending}>
            {t("cancel")}
          </button>
          <button
            type="submit"
            form="bulk-tags-form"
            className="ws-btn ws-btn-accent"
            disabled={hasMovement || chosen.length === 0 || mutation.isPending}
          >
            {mutation.isPending ? t("saving") : t("apply")}
          </button>
        </>
      }
    >
      <form id="bulk-tags-form" onSubmit={onSubmit} className="form-stack">
        {hasMovement ? (
          <p role="alert" className="err">
            {t("movementNotAllowed")}
          </p>
        ) : (
          <TagPicker
            id={isAdd ? "bulk-add-tags" : "bulk-remove-tags"}
            label={isAdd ? t("addTagsField") : t("removeTagsField")}
            value={chosen}
            onChange={(next) => {
              setChosen(next);
              if (error) setError("");
            }}
            allowCreate={isAdd}
            includeArchived={!isAdd}
          />
        )}
        {error && (
          <p role="alert" className="err">
            {error}
          </p>
        )}
      </form>
    </ShellDialog>
  );
}
