"""The WhatsApp messages of a shared bill (split-bill D6). They open a chat with the text filled in; the owner sends."""

from __future__ import annotations

from datetime import date
from urllib.parse import quote

from app.errors import ErrorCode, api_error
from app.i18n import format_money, t
from app.services.split_bills import owing_members

CHAT_LINK = "https://wa.me/"
# WhatsApp's own formatting marks inside a name would break the bold text around it.
FORMATTING_MARKS = str.maketrans("", "", "*_~`")


def bill_messages(bill: dict, region: str) -> dict:
    """One message for a group, and one per person: what each owes, and a summary for a payer who is not the owner."""
    if bill["split"].problems:
        raise api_error(409, ErrorCode.SPLIT_BILL_NOT_READY)
    text = BillText(bill, region)
    people = []
    for row in owing_members(bill):
        if not row["is_self"]:
            people.append(_message(row, "share", text.share(row)))
    if not bill["payer_is_self"]:
        payer = {"person_id": bill["payer_person_id"], "name": bill["payer_name"], "phone": bill["payer_phone"],
                 "message_opened_at": bill["payer_opened_at"]}
        if owing_members(bill):
            people.append(_message(payer, "summary", text.summary(payer)))
    group = text.group()
    return {"group": {"text": group, "link": chat_link(None, group)}, "people": people}


def chat_link(phone: str | None, text: str) -> str:
    return f"{CHAT_LINK}{phone or ''}?text={quote(text, safe='')}"


def _message(member: dict, kind: str, text: str) -> dict:
    return {
        "person_id": str(member["person_id"]), "name": member["name"], "kind": kind, "text": text,
        "link": chat_link(member["phone"], text) if member["phone"] else None,
        "opened_at": member["message_opened_at"].isoformat() if member["message_opened_at"] else None,
    }


class BillText:
    def __init__(self, bill: dict, region: str):
        self.bill = bill
        self.language = bill["message_language"]
        self.region = region
        self.title = plain(bill["title"]) or self.say("untitled")
        self.payer = plain(bill["payer_name"])

    def say(self, key: str, **params) -> str:
        return t(self.language, f"split_bill.{key}", **params)

    def money(self, amount: int) -> str:
        return ("-" if amount < 0 else "") + format_money(abs(amount), self.region, "figure")

    def day(self) -> str:
        value: date = self.bill["bill_date"]
        return f"{value.day} {t(self.language, f'labels.moment.month.{value.month}')} {value.year}"

    def items(self, member: dict) -> list[str]:
        share = self.bill["split"].shares[str(member["person_id"])]
        lines = [self.say("item", name=plain(self.bill["lines"][index]["name"]), amount=self.money(amount))
                 for index, amount in share.lines.items()]
        if share.fees:
            lines.append(self.say("fees" if share.fees > 0 else "discount", amount=self.money(share.fees)))
        return lines

    def total(self, member: dict) -> str:
        return self.money(self.bill["split"].shares[str(member["person_id"])].total)

    def payment(self) -> list[str]:
        lines = [
            self.say("payment_holder" if item["holder"] else "payment", provider=plain(item["provider"]),
                     number=plain(item["number"]), **({"holder": plain(item["holder"])} if item["holder"] else {}))
            for item in self.bill["payments"]
        ]
        return [self.say("transfer", payer=self.payer), *lines] if lines else [self.say("transfer_plain", payer=self.payer)]

    def group(self) -> str:
        blocks = [[
            self.say("heading", title=self.title),
            self.say("meta", date=self.day(), total=self.money(self.bill["split"].total)),
            self.say("paid_by", payer=self.payer),
        ]]
        sharing = [row for row in self.bill["members"] if self.bill["split"].shares[str(row["person_id"])].total]
        if not any(line["weights"] for line in self.bill["lines"]):
            # Everyone has the same items, so one line each says it all.
            blocks.append([self.say("equal", count=len(sharing)), *(
                self.say("item_payer" if row["person_id"] == self.bill["payer_person_id"] else "item",
                         name=plain(row["name"]), amount=self.total(row))
                for row in sharing
            )])
            sharing = []
        for member in sharing:
            is_payer = member["person_id"] == self.bill["payer_person_id"]
            blocks.append([
                self.say("person_payer" if is_payer else "person", name=plain(member["name"]), total=self.total(member)),
                *self.items(member),
            ])
        blocks.append(self.payment())
        return joined(blocks)

    def share(self, member: dict) -> str:
        return joined([
            [self.say("greeting", name=plain(member["name"]), title=self.title, date=self.day())],
            [*self.items(member), self.say("total", total=self.total(member))],
            self.payment(),
        ])

    def summary(self, payer: dict) -> str:
        owing = owing_members(self.bill)
        amount = sum(self.bill["split"].shares[str(row["person_id"])].total for row in owing)
        return joined([
            [self.say("summary_greeting", name=plain(payer["name"]), title=self.title, date=self.day())],
            [*(self.say("item", name=plain(row["name"]), amount=self.total(row)) for row in owing),
             self.say("total", total=self.money(amount))],
        ])


def plain(value: str | None) -> str:
    return (value or "").translate(FORMATTING_MARKS).strip()


def joined(blocks: list[list[str]]) -> str:
    return "\n\n".join("\n".join(block) for block in blocks)
