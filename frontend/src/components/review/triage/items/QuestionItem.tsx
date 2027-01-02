"use client";

import { useRef, useState } from "react";
import { useTranslations } from "next-intl";
import { AnswerDialog } from "@/components/review/AnswerDialog";
import { bucketName } from "@/components/beranda/words";
import type { Words } from "@/lib/i18n/types";
import { asksForPurchase, type PurposeQuestionEntry, type PurposeSuggestion } from "@/lib/review";
import { Answer, AnswerList } from "../Answers";
import { SignedAmount } from "../ItemBody";
import { dateTime } from "../copy";
import type { ItemContext, ItemParts, SaveResult } from "../types";
import { ExistingSides, OtherCounterpart, counterpartChoices } from "./Counterparts";
import type { AwaitingHandlers } from "./MovementItems";

export type PurposeAnswerBody = { suggestion_id: string } | { text: string };

/** The accounts an arrival can come from besides the suggested ones (learn-arrival-sources). */
export type SourceHandlers = Pick<AwaitingHandlers, "accounts" | "candidates" | "onComplete" | "onLinkExisting">;

function asksForSource(entry: PurposeQuestionEntry): boolean {
  return entry.question.suggestions.some((suggestion) => suggestion.kind === "source_account" || suggestion.kind === "not_own_account");
}

function suggestionDetail({ t, format }: Words, suggestion: PurposeSuggestion, first: boolean, hidden: boolean): string {
  if (suggestion.kind === "not_own_account") return t("review.answer.notOwnDetail");
  if (suggestion.kind === "not_purchase") return t("review.answer.notPurchaseDetail");
  if (suggestion.kind === "typed") {
    return [
      first ? t("review.answer.suggested") : null,
      t("review.answer.alreadyRecorded", { date: suggestion.date ? format.shortDateAt(suggestion.date) : "" }),
      hidden || suggestion.amount == null ? null : format.money(suggestion.amount),
    ].filter(Boolean).join(" · ");
  }
  if (suggestion.kind === "source_account") {
    const { basis } = suggestion;
    if (!basis) return t("review.answer.fromAccount");
    return [
      first ? t("review.answer.suggested") : null,
      t("review.answer.choiceBasis", { agreeing: format.integer(basis.agreeing), support: format.integer(basis.support) }),
    ].filter(Boolean).join(" · ");
  }
  return [
    first ? t("review.answer.suggested") : null,
    suggestion.category_name === suggestion.label ? null : suggestion.category_name,
    suggestion.kakeibo ? bucketName(t, suggestion.kakeibo) : null,
    suggestion.kind === "habit" && suggestion.basis
      ? t("review.answer.habitBasis", { agreeing: format.integer(suggestion.basis.agreeing), support: format.integer(suggestion.basis.support) })
      : null,
  ].filter(Boolean).join(" · ");
}

/** The server's suggestions, numbered with "Saran" first (E), then the quiet "Jawab sendiri" (D9, D11). */
function QuestionAnswers({
  entry,
  question,
  ctx,
  onAnswer,
  source,
}: {
  entry: PurposeQuestionEntry;
  question: string;
  ctx: ItemContext;
  onAnswer: (body: PurposeAnswerBody) => Promise<SaveResult>;
  source: SourceHandlers;
}) {
  const t = useTranslations();
  const [typing, setTyping] = useState(false);
  const opener = useRef<HTMLButtonElement>(null);
  const close = () => {
    setTyping(false);
    opener.current?.focus();
  };
  const { suggestions } = entry.question;
  const suggested = new Set(suggestions.map((suggestion) => suggestion.account_id));
  const otherAccounts = asksForSource(entry)
    ? counterpartChoices(source.accounts, entry.transaction.account_id).filter((account) => !account.credit && !suggested.has(account.id))
    : [];
  return (
    <>
      {suggestions.length > 0 && (
        <AnswerList labelledBy={ctx.headingId}>
          {suggestions.map((suggestion, index) => (
            <Answer
              key={suggestion.id}
              n={index + 1}
              primary={index === 0 && suggestion.kind !== "not_purchase"}
              disabled={ctx.pending}
              label={suggestion.label}
              detail={suggestionDetail(ctx.words, suggestion, index === 0, ctx.hidden)}
              onClick={() => void onAnswer({ suggestion_id: suggestion.id })}
            />
          ))}
        </AnswerList>
      )}
      <OtherCounterpart accounts={otherAccounts} outgoing={false} pending={ctx.pending} onChoose={(accountId) => source.onComplete(entry.transaction, accountId)} />
      <ExistingSides leg={entry.transaction} candidates={source.candidates} ctx={ctx} onLink={source.onLinkExisting} onCreate={source.onComplete} />
      {entry.question.allows_text !== false && (
        <div className="tj-after">
          <button ref={opener} type="button" className="ws-btn ws-btn-quiet" aria-haspopup="dialog" onClick={() => setTyping(true)}>
            {t("review.answer.typeOwn")}
          </button>
        </div>
      )}
      <AnswerDialog
        open={typing}
        onClose={close}
        question={question}
        maxLength={entry.question.text_max_length}
        onSave={async (text) => {
          const result = await onAnswer({ text });
          if (result.saved) setTyping(false);
          return result;
        }}
      />
    </>
  );
}

/** The question while balances are hidden; what a salary-worded arrival differs in is still said. */
function questionWithoutAmount({ t }: Words, entry: PurposeQuestionEntry): string {
  const { question, transaction } = entry;
  const account = transaction.account_name;
  if (question.prompt_code === "questions.purpose.arrival_source") return t("review.question.awaitingIn", { account });
  if (question.prompt_code === "questions.purpose.income_salary_amount") return t("review.question.salaryAmountHidden", { account });
  if (question.prompt_code === "questions.purpose.income_salary_recorded") {
    return t("review.question.salaryRecordedHidden", { account, date: String(question.prompt_params?.date ?? "") });
  }
  if (asksForPurchase(entry)) {
    const credit = { account: String(question.prompt_params?.account ?? "") };
    return question.prompt_code === "questions.set_aside.rest" ? t("review.question.restHidden", credit) : t("review.question.purchaseHidden", credit);
  }
  if (question.merchant) return t("review.question.shopHidden", { shop: question.merchant, account });
  return t("review.question.purposeHidden", { account });
}

/** "Belum dikenali": the server's question, or one without its amount while balances are hidden (D9, D17). */
export function questionParts(
  entry: PurposeQuestionEntry,
  ctx: ItemContext,
  onAnswer: (body: PurposeAnswerBody) => Promise<SaveResult>,
  source: SourceHandlers,
): ItemParts {
  const { t, format } = ctx.words;
  const { transaction } = entry;
  const income = transaction.type === "income";
  const purchase = asksForPurchase(entry);
  const shop = entry.question.merchant;
  const question = ctx.hidden ? questionWithoutAmount(ctx.words, entry) : entry.question.prompt;
  return {
    question,
    meta: [
      purchase ? t("review.meta.setAside") : shop ?? (income ? t("review.meta.moneyIn") : t("review.meta.noStore")),
      <SignedAmount key="amount" amount={transaction.amount} direction={purchase ? "transfer" : income ? "income" : "expense"} />,
      dateTime(format, transaction.date),
      transaction.account_name,
    ],
    answers: <QuestionAnswers key={`answers:${entry.event_id}`} entry={entry} question={question} ctx={ctx} onAnswer={onAnswer} source={source} />,
    raw: transaction.name,
  };
}
