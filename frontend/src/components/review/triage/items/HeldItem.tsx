"use client";

import { useId, useRef, useState, type FormEvent } from "react";
import { useQuery } from "@tanstack/react-query";
import { useTranslations } from "next-intl";
import { AnswerDialog } from "@/components/review/AnswerDialog";
import type { CategoriesState } from "@/components/review/CategoryDialog";
import { HeldRecordDialog, type HeldResolution } from "@/components/review/HeldRecordDialog";
import type { AccountOptionItem } from "@/components/ui/AccountSelectOptions";
import { api } from "@/lib/api";
import type { Translate } from "@/lib/i18n/types";
import { queryKeys } from "@/lib/queryKeys";
import { newReplyId, type HeldNotification, type SourcePocketOptions } from "@/lib/review";
import { Answer, AnswerList, NestedAnswers } from "../Answers";
import { SignedAmount } from "../ItemBody";
import { dateTime, heldDirection } from "../copy";
import type { ItemContext, ItemParts, SaveResult } from "../types";
import { counterpartChoices } from "./MovementItems";

/** The server's limit for a sender's name. */
const SENDER_NAME_MAX_LENGTH = 80;

/** One request to `/ingest/notifications/<event id>/<path>`, the endpoints the companion uses. */
export type HeldRequest =
  | { path: "retry" | "dismiss"; body?: undefined }
  | { path: "resolve"; body: HeldResolution }
  | { path: "confirm-mapping"; body: { account_id: string; question_id?: string } }
  | { path: "confirm-sender"; body: { question_id: string; reply_id: string; action: "name" | "unknown"; name?: string } }
  | { path: "confirm-source-pocket"; body: { question_id: string; reply_id: string; account_id: string } };

export interface HeldHandlers {
  accounts: AccountOptionItem[];
  categories: CategoriesState;
  onAnswer: (item: HeldNotification, request: HeldRequest) => Promise<SaveResult>;
}

/** Codes of a failure in the model, its configuration or the database rather than in the notification. */
const PROCESSING_FAILURE = /^(provider_|ai_disabled$|processor_|database_|worker_)/;
/** Error texts that need figures a held notification does not carry. */
const NEEDS_FIGURES = new Set(["insufficient_funds", "insufficient_units"]);

/** Why the notification became no transaction, in the interface language (fix-notification-trust D14). */
function HeldReason({ item }: { item: HeldNotification }) {
  const t = useTranslations("review.held");
  // The server's code is any string, also one this version does not know.
  const errors = useTranslations("errors") as unknown as { (code: string): string; has: (code: string) => boolean };
  if (item.retrying) return t("retrying");
  if (item.confirmation || item.mapping_proposal) return t("waitsForAnswer");
  if (item.reason && PROCESSING_FAILURE.test(item.reason)) return t("processingFailed");
  const code = item.reason;
  return code && !NEEDS_FIGURES.has(code) && errors.has(code) ? errors(code) : t("unclear");
}

function questionText(t: Translate, item: HeldNotification): string {
  const { confirmation, mapping_proposal: proposal } = item;
  if (confirmation?.type === "sender") return t("review.held.question.sender", { sender: confirmation.masked_sender });
  if (confirmation?.type === "source_pocket") {
    return confirmation.destination_label
      ? t("review.held.question.pocketFor", { destination: confirmation.destination_label })
      : t("review.held.question.pocket");
  }
  if (proposal) return t("review.held.question.account", { name: proposal.name });
  return item.retrying ? t("review.held.question.retrying", { app: item.app }) : t("review.held.question.record", { app: item.app });
}

interface Choice {
  id: string;
  label: string;
}

/** The accounts or pockets that are not among the numbered answers, as a select with its own button. */
function OtherChoice({ id, label, choices, pending, onChoose }: {
  id: string;
  label: string;
  choices: Choice[];
  pending: boolean;
  onChoose: (accountId: string) => void;
}) {
  const t = useTranslations("review");
  const [chosen, setChosen] = useState("");
  const [missing, setMissing] = useState(false);
  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    setMissing(!chosen);
    if (chosen) onChoose(chosen);
  };
  return (
    <form id={id} noValidate onSubmit={submit} className="tj-other">
      <div className="field">
        <label htmlFor={`${id}-select`}>{label}</label>
        <select
          id={`${id}-select`}
          className="border field-control"
          value={chosen}
          aria-invalid={missing ? true : undefined}
          aria-describedby={missing ? `${id}-error` : undefined}
          onChange={(event) => setChosen(event.target.value)}
        >
          <option value="">{t("answer.chooseAccount")}</option>
          {choices.map((choice) => (
            <option key={choice.id} value={choice.id}>
              {choice.label}
            </option>
          ))}
        </select>
        {missing && (
          <p id={`${id}-error`} className="err">
            {t("held.needAccount")}
          </p>
        )}
      </div>
      <button type="submit" className="ws-btn" disabled={pending}>
        {t("held.useAccount")}
      </button>
    </form>
  );
}

/** Every pocket the server accepts for this question; the companion loads the same list. */
function OtherPockets({ id, item, shown, pending, onChoose }: {
  id: string;
  item: HeldNotification;
  shown: ReadonlySet<string>;
  pending: boolean;
  onChoose: (accountId: string) => void;
}) {
  const t = useTranslations("review.held");
  const common = useTranslations("common");
  const pockets = useQuery<{ result: SourcePocketOptions }>({
    queryKey: [...queryKeys.review.all, "source-pockets", item.event_id],
    queryFn: () => api.get(`/ingest/notifications/${item.event_id}/source-pockets`),
  });
  if (pockets.isError) {
    return (
      <p id={id} className="t-meta tj-line">
        {t("pocketsError")}{" "}
        <button type="button" className="ws-linkbtn" onClick={() => void pockets.refetch()}>
          {common("tryAgain")}
        </button>
      </p>
    );
  }
  if (!pockets.data) return <p id={id} className="t-meta tj-line">{t("pocketsLoading")}</p>;
  const choices = pockets.data.result.options.filter((option) => !shown.has(option.id));
  return <OtherChoice id={id} label={t("otherPocket")} choices={choices} pending={pending} onChoose={onChoose} />;
}

type Opened = "none" | "other" | "dismiss";

/**
 * A held notification's numbered answers: the open question's choices with the server's proposal first (E), then the
 * actions the server accepts. "Abaikan" asks once more in a nested list, because it has no Urungkan.
 */
function HeldAnswers({ item, question, ctx, handlers }: { item: HeldNotification; question: string; ctx: ItemContext; handlers: HeldHandlers }) {
  const t = useTranslations("review.held");
  const baseId = useId();
  const [opened, setOpened] = useState<Opened>("none");
  const [dialog, setDialog] = useState<"none" | "record" | "sender">("none");
  const recordOpener = useRef<HTMLButtonElement>(null);
  const senderOpener = useRef<HTMLButtonElement>(null);
  const toggle = (next: Opened) => setOpened((current) => (current === next ? "none" : next));
  const send = (request: HeldRequest) => handlers.onAnswer(item, request);
  const closeDialog = () => {
    (dialog === "sender" ? senderOpener : recordOpener).current?.focus();
    setDialog("none");
  };

  const { confirmation, mapping_proposal: proposal } = item;
  const sender = confirmation?.type === "sender" ? confirmation : null;
  const pocket = confirmation?.type === "source_pocket" ? confirmation : null;
  const proposed = proposal && !sender && !pocket ? proposal : null;

  let choices: (Choice & { suggested: boolean })[] = [];
  let choose: (accountId: string) => void = () => {};
  if (pocket) {
    choices = (pocket.quick_options ?? []).map((option) => ({ ...option, suggested: option.id === pocket.suggested_account_id }));
    choose = (accountId) =>
      void send({ path: "confirm-source-pocket", body: { question_id: pocket.question_id, reply_id: newReplyId(), account_id: accountId } });
  } else if (proposed) {
    choices = [proposed.proposed, ...proposed.alternatives].flatMap((account, index) =>
      account.label ? [{ id: account.id, label: account.label, suggested: index === 0 }] : [],
    );
    choose = (accountId) =>
      void send({
        path: "confirm-mapping",
        body: { account_id: accountId, ...(confirmation?.type === "account" ? { question_id: confirmation.question_id } : {}) },
      });
  }
  const shown = new Set(choices.map((choice) => choice.id));
  const otherId = `${baseId}-other`;
  const dismissId = `${baseId}-dismiss`;

  let n = 1;
  return (
    <>
      <AnswerList labelledBy={ctx.headingId}>
        {choices.map((choice) => (
          <Answer
            key={choice.id}
            n={n++}
            primary={choice.suggested}
            disabled={ctx.pending}
            label={choice.label}
            detail={choice.suggested ? t("suggested") : undefined}
            onClick={() => choose(choice.id)}
          />
        ))}
        {(pocket || proposed) && (
          <Answer
            n={n++}
            disabled={ctx.pending}
            label={pocket ? t("otherPocket") : t("otherAccount")}
            expanded={opened === "other"}
            controls={opened === "other" ? otherId : undefined}
            onClick={() => toggle("other")}
          />
        )}
        {sender && (
          <>
            <Answer ref={senderOpener} n={n++} disabled={ctx.pending} label={t("nameSender")} detail={t("nameSenderDetail")} onClick={() => setDialog("sender")} />
            <Answer
              n={n++}
              disabled={ctx.pending}
              label={t("unknownSender")}
              detail={t("unknownSenderDetail")}
              onClick={() => void send({ path: "confirm-sender", body: { question_id: sender.question_id, reply_id: newReplyId(), action: "unknown" } })}
            />
          </>
        )}
        {item.actions.includes("retry") && (
          <Answer n={n++} disabled={ctx.pending} label={t("retry")} detail={t("retryDetail")} onClick={() => void send({ path: "retry" })} />
        )}
        {item.actions.includes("record") && (
          <Answer ref={recordOpener} n={n++} disabled={ctx.pending} label={t("record")} detail={t("recordDetail")} onClick={() => setDialog("record")} />
        )}
        {item.actions.includes("dismiss") && (
          <Answer
            n={n++}
            disabled={ctx.pending}
            label={t("dismiss")}
            detail={t("dismissDetail")}
            expanded={opened === "dismiss"}
            controls={opened === "dismiss" ? dismissId : undefined}
            onClick={() => toggle("dismiss")}
          />
        )}
      </AnswerList>
      {opened === "other" && pocket && <OtherPockets id={otherId} item={item} shown={shown} pending={ctx.pending} onChoose={choose} />}
      {opened === "other" && proposed && (
        <OtherChoice
          id={otherId}
          label={t("otherAccount")}
          choices={counterpartChoices(handlers.accounts, "").filter((account) => !account.credit && !shown.has(account.id))}
          pending={ctx.pending}
          onChoose={choose}
        />
      )}
      {opened === "dismiss" && (
        <NestedAnswers id={dismissId} title={t("dismissTitle")} note={<p className="t-meta tj-line">{t("dismissNote")}</p>}>
          <Answer n={1} disabled={ctx.pending} label={t("dismissConfirm")} onClick={() => void send({ path: "dismiss" })} />
          <Answer n={2} disabled={ctx.pending} label={t("dismissCancel")} onClick={() => setOpened("none")} />
        </NestedAnswers>
      )}
      {sender && (
        <AnswerDialog
          open={dialog === "sender"}
          onClose={closeDialog}
          question={question}
          maxLength={SENDER_NAME_MAX_LENGTH}
          onSave={async (name) => {
            const result = await send({ path: "confirm-sender", body: { question_id: sender.question_id, reply_id: newReplyId(), action: "name", name } });
            if (result.saved) setDialog("none");
            return result;
          }}
        />
      )}
      <HeldRecordDialog
        open={dialog === "record"}
        onClose={closeDialog}
        item={item}
        accounts={handlers.accounts}
        categories={handlers.categories}
        onSave={async (body) => {
          const result = await send({ path: "resolve", body });
          if (result.saved) setDialog("none");
          return result;
        }}
      />
    </>
  );
}

/** "Belum dicatat" and "Diulang otomatis": what arrived, why it is not a transaction, and what the owner can do. */
export function heldParts(item: HeldNotification, ctx: ItemContext, handlers: HeldHandlers): ItemParts {
  const { t, format } = ctx.words;
  const question = questionText(t, item);
  return {
    question,
    meta: [
      item.app,
      item.amount === null ? t("review.meta.amountUnreadable") : <SignedAmount key="amount" amount={item.amount} direction={heldDirection(item)} />,
      dateTime(format, item.at),
    ],
    note: <HeldReason item={item} />,
    answers: <HeldAnswers key={`answers:${item.event_id}`} item={item} question={question} ctx={ctx} handlers={handlers} />,
    // The captured text states amounts, so it is hidden together with them (D14).
    raw: ctx.hidden ? t("review.held.textHidden") : item.text,
  };
}
