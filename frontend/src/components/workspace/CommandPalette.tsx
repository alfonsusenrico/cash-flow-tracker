"use client";

import { useContext, useEffect, useId, useMemo, useRef, useState, type KeyboardEvent } from "react";
import { useRouter } from "next/navigation";
import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { api } from "@/lib/api";
import { ledgerHref } from "@/lib/ledgerFilters";
import { queryKeys } from "@/lib/queryKeys";
import { getTags } from "@/lib/tags";
import { Icon, type IconName } from "@/components/ui/Icon";
import type { AccountItem, AccountsResponse } from "@/components/accounts/types";
import { WorkspaceContext } from "./context";
import { MaskedMoney, useMoney } from "./money";
import { LEDGER_HREF, NAV_LINKS, REPORT_LINK, SETTINGS_LINK } from "./navigation";
import { ShellDialog } from "./ShellDialog";

interface CommandItem {
  id: string;
  group: "actions" | "pages" | "accounts" | "tags" | "search";
  icon: IconName;
  label: string;
  meta?: string;
  aside?: string;
  maskedAside?: boolean;
  keywords: string;
  onSelect: () => void;
}

const GROUP_ORDER: CommandItem["group"][] = ["actions", "pages", "accounts", "tags", "search"];

/** Each account once, its pockets after it: `/accounts` lists a pocket both on its own and inside its account. */
function listedAccounts(accounts: AccountItem[]): { account: AccountItem; parentName: string | null }[] {
  const nested = new Set(accounts.flatMap((account) => (account.children ?? []).map((child) => child.id)));
  return accounts
    .filter((account) => !nested.has(account.id))
    .flatMap((account) => [
      { account, parentName: null },
      ...(account.children ?? []).map((child) => ({ account: child, parentName: account.name })),
    ])
    .filter(({ account }) => !account.is_archived);
}

/**
 * Keyboard-first Command Palette opened via ⌘K / Ctrl+K, the top-bar search trigger,
 * or Lainnya on phones. Uses ARIA combobox + grouped listbox semantics with `aria-activedescendant`.
 */
export function CommandPalette({ open, onClose }: { open: boolean; onClose: () => void }) {
  const router = useRouter();
  const t = useTranslations();
  const workspace = useContext(WorkspaceContext);
  const money = useMoney();
  const baseId = useId();
  const inputRef = useRef<HTMLInputElement>(null);

  const [query, setQuery] = useState("");
  const [active, setActive] = useState(0);

  const accountsQuery = useQuery<AccountsResponse>({
    queryKey: queryKeys.accounts,
    queryFn: () => api.get("/accounts"),
    enabled: open,
  });
  const tagsQuery = useQuery({
    queryKey: queryKeys.tags.list(false),
    queryFn: () => getTags(false),
    enabled: open,
  });

  useEffect(() => {
    if (!open) {
      setQuery("");
      setActive(0);
      return;
    }
    const timer = window.setTimeout(() => inputRef.current?.focus(), 0);
    return () => window.clearTimeout(timer);
  }, [open]);

  const run = (action: () => void) => {
    onClose();
    action();
  };

  const trimmed = query.trim();
  const needle = trimmed.toLowerCase();

  const items = useMemo<CommandItem[]>(() => {
    const all: CommandItem[] = [];

    if (workspace) {
      all.push(
        {
          id: "action-add",
          group: "actions",
          icon: "plus",
          label: t("commandPalette.actions.addTransaction"),
          aside: "N",
          keywords: `${t("commandPalette.actions.addTransaction")} ${t("shell.add")}`,
          onSelect: () => run(workspace.openCapture),
        },
        {
          id: "action-move",
          group: "actions",
          icon: "swap",
          label: t("commandPalette.actions.moveMoney"),
          keywords: `${t("commandPalette.actions.moveMoney")} ${t("terms.transfer")}`,
          onSelect: () => run(() => workspace.openMovementCapture({})),
        },
        {
          id: "action-batch-balance",
          group: "actions",
          icon: "sliders",
          label: t("commandPalette.actions.batchBalance"),
          keywords: `${t("commandPalette.actions.batchBalance")} ${t("nav.accounts")}`,
          onSelect: () => run(() => router.push("/accounts?sesuaikan=semua")),
        },
        {
          id: "action-privacy",
          group: "actions",
          icon: workspace.hideBalances ? "eye" : "eye-off",
          label: workspace.hideBalances
            ? t("commandPalette.actions.showBalances")
            : t("commandPalette.actions.hideBalances"),
          keywords: `${t("commandPalette.actions.hideBalances")} ${t("commandPalette.actions.showBalances")}`,
          onSelect: () => run(workspace.toggleHideBalances),
        },
        {
          id: "action-theme-light",
          group: "actions",
          icon: "sun",
          label: t("commandPalette.actions.themeLight"),
          keywords: `${t("commandPalette.actions.themeLight")} ${t("common.theme.label")}`,
          onSelect: () => run(() => workspace.setThemeChoice("light")),
        },
        {
          id: "action-theme-dark",
          group: "actions",
          icon: "moon",
          label: t("commandPalette.actions.themeDark"),
          keywords: `${t("commandPalette.actions.themeDark")} ${t("common.theme.label")}`,
          onSelect: () => run(() => workspace.setThemeChoice("dark")),
        },
        {
          id: "action-theme-system",
          group: "actions",
          icon: "monitor",
          label: t("commandPalette.actions.themeSystem"),
          keywords: `${t("commandPalette.actions.themeSystem")} ${t("common.theme.label")}`,
          onSelect: () => run(() => workspace.setThemeChoice("system")),
        },
        {
          id: "action-help",
          group: "actions",
          icon: "help",
          label: t("commandPalette.actions.help"),
          aside: "?",
          keywords: t("commandPalette.actions.help"),
          onSelect: () => run(workspace.openHelp),
        },
      );
    }

    for (const link of [...NAV_LINKS, REPORT_LINK, SETTINGS_LINK]) {
      const label = t(`nav.${link.key}`);
      all.push({
        id: `page-${link.key}`,
        group: "pages",
        icon: link.icon,
        label,
        keywords: `${label} ${link.href}`,
        onSelect: () => run(() => router.push(link.href)),
      });
    }

    all.push({
      id: "page-credit-ledger",
      group: "pages",
      icon: "credit-card",
      label: t("commandPalette.creditLedger"),
      keywords: `${t("commandPalette.creditLedger")} ${t("commandPalette.creditWords")}`,
      onSelect: () => run(() => router.push(ledgerHref({ type: "credit" }))),
    });

    for (const { account, parentName } of listedAccounts(accountsQuery.data?.accounts ?? [])) {
      const label = parentName ? `${parentName} · ${account.name}` : account.name;
      all.push({
        id: `acc-${account.id}`,
        group: "accounts",
        icon: account.type === "credit" ? "credit-card" : "wallet",
        label,
        aside: workspace?.hideBalances ? t("common.hidden") : money(account.balance),
        maskedAside: true,
        keywords: account.type === "credit" ? `${label} ${t("commandPalette.creditWords")}` : label,
        onSelect: () => run(() => router.push(`/accounts?akun=${encodeURIComponent(account.id)}`)),
      });
    }

    for (const tag of tagsQuery.data?.tags ?? []) {
      if (tag.archived) continue;
      all.push({
        id: `tag-${tag.id}`,
        group: "tags",
        icon: "tag",
        label: tag.name,
        aside: t("commandPalette.tagMeta", { count: tag.transaction_count }),
        keywords: `${tag.name} ${t("commandPalette.groups.tags")}`,
        onSelect: () => run(() => router.push(`${LEDGER_HREF}?tag=${encodeURIComponent(tag.id)}`)),
      });
    }

    const words = needle.split(/\s+/).filter(Boolean);
    const filtered = all.filter((item) => {
      const text = `${item.label} ${item.keywords}`.toLowerCase();
      return words.every((word) => text.includes(word));
    });

    if (trimmed) {
      filtered.push({
        id: "search-ledger",
        group: "search",
        icon: "search",
        label: t("commandPalette.searchFor", { query: trimmed }),
        keywords: trimmed,
        onSelect: () => run(() => router.push(`${LEDGER_HREF}?q=${encodeURIComponent(trimmed)}`)),
      });
    }

    return filtered;
    // `run` closes over `onClose`; keep memo deterministic on data and query changes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [workspace, accountsQuery.data, tagsQuery.data, needle, trimmed, t, money, router]);

  const grouped = useMemo(() => {
    const sections: { group: CommandItem["group"]; items: CommandItem[] }[] = [];
    for (const group of GROUP_ORDER) {
      const groupItems = items.filter((item) => item.group === group);
      if (groupItems.length > 0) sections.push({ group, items: groupItems });
    }
    return sections;
  }, [items]);

  const ordered = useMemo(() => grouped.flatMap((section) => section.items), [grouped]);
  const safeActive = ordered.length ? Math.min(active, ordered.length - 1) : -1;
  const activeItem = safeActive >= 0 ? ordered[safeActive] : null;
  const listId = `${baseId}-list`;
  const optionId = (id: string) => `${baseId}-opt-${id}`;

  useEffect(() => {
    if (!activeItem) return;
    document.getElementById(optionId(activeItem.id))?.scrollIntoView?.({ block: "nearest" });
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [activeItem?.id]);

  const onKeyDown = (event: KeyboardEvent<HTMLInputElement>) => {
    if (!ordered.length) return;
    if (event.key === "ArrowDown") {
      event.preventDefault();
      setActive((safeActive + 1) % ordered.length);
    } else if (event.key === "ArrowUp") {
      event.preventDefault();
      setActive((safeActive - 1 + ordered.length) % ordered.length);
    } else if (event.key === "Home") {
      event.preventDefault();
      setActive(0);
    } else if (event.key === "End") {
      event.preventDefault();
      setActive(ordered.length - 1);
    } else if (event.key === "Enter") {
      event.preventDefault();
      activeItem?.onSelect();
    }
  };

  return (
    <ShellDialog discardable
      open={open}
      onClose={onClose}
      title={t("commandPalette.title")}
      width={560}
      closeLabel={t("commandPalette.close")}
      className="cmd-pal"
    >
      <div className="cmd-input-wrap">
        <span className="ico" aria-hidden="true">
          <Icon name="search" className="h-4 w-4" />
        </span>
        <input
          ref={inputRef}
          type="search"
          role="combobox"
          aria-expanded="true"
          aria-controls={listId}
          aria-autocomplete="list"
          aria-activedescendant={activeItem ? optionId(activeItem.id) : undefined}
          aria-label={t("commandPalette.inputLabel")}
          placeholder={t("commandPalette.placeholder")}
          className="cmd-input"
          autoComplete="off"
          value={query}
          onChange={(event) => {
            setQuery(event.target.value);
            setActive(0);
          }}
          onKeyDown={onKeyDown}
        />
      </div>
      <div id={listId} role="listbox" aria-label={t("commandPalette.listLabel")} className="cmd-list">
        {grouped.length === 0 ? (
          <p className="cmd-empty">{t("commandPalette.empty")}</p>
        ) : (
          grouped.map((section) => {
            const groupHeadingId = `${baseId}-grp-${section.group}`;
            return (
              <div key={section.group} role="group" aria-labelledby={groupHeadingId} className="cmd-group">
                <div id={groupHeadingId} className="cmd-group-h" aria-hidden="true">
                  {t(`commandPalette.groups.${section.group}`)}
                </div>
                {section.items.map((item) => {
                  const index = ordered.indexOf(item);
                  const selected = index === safeActive;
                  return (
                    <div
                      key={item.id}
                      id={optionId(item.id)}
                      role="option"
                      aria-selected={selected}
                      className="cmd-opt"
                      onMouseEnter={() => setActive(index)}
                      onClick={item.onSelect}
                    >
                      <Icon name={item.icon} className="h-4 w-4 shrink-0" />
                      <span className="cmd-opt-main">
                        <span className="cmd-opt-title">{item.label}</span>
                        {item.meta && <span className="cmd-opt-meta">{item.meta}</span>}
                      </span>
                      {item.aside &&
                        (item.maskedAside && workspace?.hideBalances ? (
                          <span className="cmd-opt-aside mask" role="img" aria-label={t("common.hidden")}>
                            ••••••
                          </span>
                        ) : item.maskedAside ? (
                          <MaskedMoney text={item.aside} className="cmd-opt-aside tabular-nums" />
                        ) : (
                          <span className="cmd-opt-aside tabular-nums">{item.aside}</span>
                        ))}
                    </div>
                  );
                })}
              </div>
            );
          })
        )}
      </div>
    </ShellDialog>
  );
}
