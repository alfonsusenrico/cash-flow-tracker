from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any

from app.services.notification_parser import ParsedNotification, parse_notification
from app.services.notification_wording import (
    delivers_code,
    denies_success,
    has_refund_context,
    is_failure_notice,
    is_settled_refund,
    is_unsettled_refund,
    proves_completion,
    refund_statement,
    without_negated_settlement,
    without_security_reminders,
)


SUPPORTED_PACKAGES = {
    "com.bca.mybca.omni.android": "bca",
    "id.co.bca.mybca.omni.android": "bca",
    "com.bca": "bca",
    "com.jago.digitalbanking": "jago",
    "com.gojek.gopay": "gopay",
    "com.gojek.app": "gopay",
    "com.gopay.wallet": "gopay",
    "com.shopeepay.id": "shopeepay",
    "com.shopee.id": "shopeepay",
    "com.stockbit.android": "stockbit",
    "com.bibit.bibitid": "bibit",
}
TEXT_FIELDS = ("title", "body_text", "big_text", "sub_text", "summary_text")
MONEY_PATTERN = re.compile(r"\b(?:Rp\.?|IDR)\s*(-?\d[\d.,]*\d|-?\d)\b", re.I)
BALANCE_PATTERN = re.compile(
    r"\b(?:saldo saat ini(?: sebesar)?|current balance(?: is)?|sisa saldo(?: (?:anda|kamu))?(?: sebesar)?|"
    r"saldo akhir(?: sebesar)?|remaining balance(?: is)?|available balance(?: is)?|"
    r"saldo (?:anda|kamu)(?: sekarang| saat ini)?(?: sebesar| adalah| jadi)?|saldo tersedia(?: sebesar)?)"
    r"\s*:?\s*(?:Rp\.?|IDR)?\s*[\d\.,]+",
    re.I,
)
# Wording that describes no completed transaction unless the text proves one anyway: failures, work in
# progress, authorisation requests awaiting a decision, and instructions with a deadline.
HARD_NOISE_PATTERN = re.compile(
    r"\b(?:failed|gagal|pending|tertunda|sedang diproses|lagi memproses|akan (?:dikirim|ditransfer)|"
    r"is requesting|confirm or reject|menunggu pembayaran|segera (?:bayar|transfer)|"
    r"monitoring transactions|notification listener (?:active|running))\b"
    r"|\bsebelum \d{1,2} [A-Za-z]{3,9}\b",
    re.I,
)
# Promotional and market wording only marks noise when the text is not a recognised
# transaction: a settled payment may still mention its cashback.
PROMOTIONAL_PATTERN = re.compile(
    r"\b(?:cashback|promo|diskon|bonus|voucher|klaim|up to|hingga)\b|\bs\.d\.", re.I
)
MARKET_INFO_PATTERN = re.compile(
    r"\b(?:IHSG|trending|net (?:buy|sell)|top (?:buy|sell)|YoY|laba bersih|aksi korporasi|"
    r"dividen\s+interim|cum\s+dividen|ex\s+dividen|yield|sell[\s-]?off|"
    r"asumsi\s+kurs|tahun\s+buku)\b|/\s*(?:saham|ton|barel|ons)\b",
    re.I,
)
# Headline figures such as "Rp1,5 T" or "Rp500 M" appear in news and offers, never in bank
# confirmations, which always write the full amount.
HEADLINE_AMOUNT_PATTERN = re.compile(
    r"\b(?:Rp\.?|IDR)\s*\d[\d.,]*\s?(?:rb|ribu|k|jt|juta|m|miliar|t|triliun)\b", re.I
)
FOREIGN_CURRENCY_PATTERN = re.compile(r"\b(?:USD|EUR|SGD|MYR)\b|\$\s*\d", re.I)
INJECTION_PATTERN = re.compile(
    r"ignore (?:all |the |your )?(?:previous|instructions|rules)|"
    r"abaikan (?:semua )?(?:instruksi|aturan)|system prompt|disclose secrets",
    re.I,
)
SETTLED_PATTERN = re.compile(
    r"\b(?:berhasil|successful|completed|received|spent|paid|terdebit|"
    r"pemasukan|pengeluaran|has sent|udah dikirim|telah menerima|"
    r"mengirimkan dana|you've moved|you have moved|has been moved|"
    r"telah dipindahkan|telah memindahkan|match di harga|"
    r"pengisian saldo|telah ditambahkan|top\s*up request|"
    r"you've sent|you have sent|dikirim|mengirim|terkirim|berhasil kirim|rdn earning|rdn spending|"
    r"you've transferred|you have transferred|sudah dapat digunakan|deposit berhasil)\b",
    re.I,
)
OUT_PATTERN = re.compile(
    r"\b(?:paid|spent|terdebit|pengeluaran|pembayaran|membayar|udah dikirim|"
    r"transfer (?:ke|to)|dikirim ke|sent to|you've sent|you have sent|mengirim|berhasil kirim|"
    r"you've transferred|you have transferred|transferred to)\b", re.I
)
IN_PATTERN = re.compile(
    r"\b(?:received|pemasukan|menerima|has sent.+to you|"
    r"mengirimkan dana.+ke ShopeePay-mu|pengisian saldo|"
    r"ditambahkan ke ShopeePay-mu|top\s*up request.+successful)\b", re.I
)


class EvidenceError(ValueError):
    """A safe, non-payload-bearing reason for withholding a financial write."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class NotificationFacts:
    status: str
    error_code: str | None
    text: str
    institution: str | None
    amount: int | None
    currency: str
    timestamp: datetime
    direction: str | None
    amount_quotes: tuple[str, ...]
    parsed: ParsedNotification
    confirmed_source_account_id: str | None = None
    ignore_reason: str | None = None
    # The fixed rules could not prove settlement or direction; only an accepted model reading can.
    needs_reading: bool = False
    # Direction and pocket names come from the event's stored model reading.
    model_reading: dict | None = None
    # The owner's learned choices decided the pocket: {"agreeing": n, "support": m} (learn-payment-pockets D7).
    pocket_basis: dict | None = None


def source_pocket_evidence(facts: NotificationFacts) -> str | None:
    if facts.parsed.source_pocket:
        return facts.parsed.source_pocket
    # Source wording must be in its own role, rather than inside the recipient name.
    match = re.search(
        r"\b(?:using|from)\s+your\s+([^\n.]+?)\s+Pocket\b",
        facts.text, re.I,
    )
    return match.group(1).strip() if match else None


def requires_source_pocket(facts: NotificationFacts) -> bool:
    if unnamed_source_move(facts) and facts.amount and facts.amount > 0:
        return True
    # Any outgoing Jago payment that names no pocket: the pocket is the owner's answer or their learned
    # choice, never an assumed default (learn-payment-pockets D1).
    return bool(
        facts.status == "candidate" and facts.institution == "jago"
        and facts.direction == "expense" and facts.amount and facts.amount > 0
        and not source_pocket_evidence(facts)
    )


def text_fingerprint(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def stored_reading(event: dict[str, Any], text: str) -> dict | None:
    """The event's accepted model reading, when it was made for exactly this text."""
    reading = event.get("model_reading")
    if not isinstance(reading, dict) or reading.get("text_hash") != text_fingerprint(text):
        return None
    if reading.get("direction") not in {"expense", "income", "internal_movement"}:
        return None
    return reading


def read_parsed(parsed: ParsedNotification, reading: dict) -> ParsedNotification:
    """Parsed facts with the reading's direction; a move takes its pocket names from the reading.

    An expense or income keeps the parser's names: its quotes may name a merchant or sender, not a pocket,
    so its account resolves as for recognised wording.
    """
    direction = reading["direction"]
    parsed = replace(
        parsed, is_financial=True,
        direction={"expense": "out", "income": "in", "internal_movement": "internal"}[direction],
    )
    if direction == "internal_movement":
        parsed = replace(parsed, source_pocket=reading.get("source_name"), target_pocket=reading.get("target_name"))
    return parsed


def unnamed_source_move(facts: NotificationFacts) -> bool:
    """A model-read Jago move whose text names no source pocket; only the owner can name it."""
    return bool(
        facts.status == "candidate" and facts.institution == "jago" and facts.direction == "internal_movement"
        and facts.model_reading is not None and not facts.model_reading.get("source_named")
    )


def notification_text(event: dict[str, Any]) -> str:
    pieces = []
    for field in TEXT_FIELDS:
        value = event.get(field)
        if isinstance(value, str) and value.strip() and value.strip() not in pieces:
            pieces.append(value.strip())
    return "\n".join(pieces)


def parse_idr_amount(value: str) -> int:
    token = re.sub(r"^(?:Rp\.?|IDR)\s*", "", value.strip(), flags=re.I)
    if not re.fullmatch(r"\d+(?:[.,]\d+)*", token):
        raise EvidenceError("invalid_amount")
    separators = {separator for separator in ".," if separator in token}
    if len(separators) == 2:
        decimal_separator = "." if token.rfind(".") > token.rfind(",") else ","
        integer, fraction = token.rsplit(decimal_separator, 1)
        grouping_separator = "," if decimal_separator == "." else "."
        if not re.fullmatch(rf"\d{{1,3}}(?:\{grouping_separator}\d{{3}})+", integer):
            raise EvidenceError("invalid_amount")
        normalized = integer.replace(grouping_separator, "") + "." + fraction
    elif separators:
        separator = next(iter(separators))
        parts = token.split(separator)
        if len(parts[-1]) == 3:
            if len(parts[0]) > 3 or any(len(part) != 3 for part in parts[1:]):
                raise EvidenceError("invalid_amount")
            normalized = "".join(parts)
        elif len(parts) == 2 and len(parts[-1]) in (1, 2):
            normalized = parts[0] + "." + parts[1]
        else:
            raise EvidenceError("invalid_amount")
    else:
        normalized = token
    try:
        amount = Decimal(normalized)
    except InvalidOperation:
        raise EvidenceError("invalid_amount") from None
    if amount != amount.to_integral_value():
        raise EvidenceError("fractional_amount")
    if not 0 < amount <= 9_223_372_036_854_775_807:
        raise EvidenceError("invalid_amount")
    return int(amount)


def collect_facts(event: dict[str, Any]) -> NotificationFacts:
    text = notification_text(event)
    package = str(event.get("package_name", "")).strip().lower()
    institution = SUPPORTED_PACKAGES.get(package)
    timestamp = event["post_time"]
    if len(text) > 12000:
        parsed = parse_notification(package, None, None, None)
        return NotificationFacts(
            status="needs_review", error_code="message_too_large", text="",
            institution=institution, amount=None, currency="IDR", timestamp=timestamp,
            direction=None, amount_quotes=(), parsed=parsed,
        )
    parsed = parse_notification(
        package, event.get("title"), event.get("body_text"), event.get("big_text")
    )
    direction = {"out": "expense", "in": "income", "internal": "internal_movement"}.get(parsed.direction)
    amounts: dict[int, list[str]] = {}
    error = None
    idr_mentions = 0
    balance_spans = [m.span() for m in BALANCE_PATTERN.finditer(text)]
    for match in MONEY_PATTERN.finditer(text):
        span = match.span()
        if any(b_start <= span[0] and span[1] <= b_end for b_start, b_end in balance_spans):
            continue
        idr_mentions += 1
        try:
            amount = parse_idr_amount(match.group(1))
            amounts.setdefault(amount, []).append(match.group(0))
        except EvidenceError as exc:
            error = exc.code
    judged = without_security_reminders(text)
    settled_refund = is_settled_refund(judged)
    if not direction:
        if settled_refund:
            direction = "income"
        elif has_refund_context(judged):
            # Refund wording mentioning "Pembayaran"/"paid" must never be forced to expense.
            direction = None
        else:
            outgoing = bool(OUT_PATTERN.search(judged))
            incoming = bool(IN_PATTERN.search(judged))
            if outgoing != incoming:
                direction = "expense" if outgoing else "income"
    settled = settled_refund or bool(
        SETTLED_PATTERN.search(without_negated_settlement(judged)) and not is_unsettled_refund(judged)
    )
    names_amount = bool(idr_mentions or FOREIGN_CURRENCY_PATTERN.search(text))
    # A settled refund may name the failed order as its reason.
    statement = refund_statement(judged) if settled_refund else judged
    noisy = bool(HARD_NOISE_PATTERN.search(statement)) or denies_success(statement)
    # A noise word or a separate failure beside proof of completion is a contradiction to read, not noise.
    contradictory = noisy and names_amount and (settled_refund or proves_completion(judged))
    recognised = (parsed.is_financial and parsed.amount is not None) or (
        len(amounts) == 1 and settled and direction is not None
    )
    status = "candidate"
    ignore_reason = None
    if not institution or not text:
        ignore_reason = "unsupported_source"
    elif delivers_code(text) or is_failure_notice(judged) or (noisy and not contradictory):
        ignore_reason = "hard_noise"
    elif not recognised and (PROMOTIONAL_PATTERN.search(text) or MARKET_INFO_PATTERN.search(text)):
        ignore_reason = "promotional_or_market"
    elif not recognised and idr_mentions and len(HEADLINE_AMOUNT_PATTERN.findall(text)) >= idr_mentions:
        ignore_reason = "headline_figures"
    elif institution in {"stockbit", "bibit"} and not recognised and not settled:
        ignore_reason = "promotional_or_market"
    elif not recognised and not names_amount:
        ignore_reason = "no_amount"
    if ignore_reason:
        status = "ignored"
        error = None
    elif INJECTION_PATTERN.search(text):
        error = "unsafe_instructions"
    elif timestamp.tzinfo is None or timestamp.utcoffset() is None:
        error = "timestamp_timezone_required"
    elif FOREIGN_CURRENCY_PATTERN.search(text):
        error = "unsupported_currency"
    elif len(amounts) != 1:
        error = "ambiguous_amount" if amounts else "missing_amount"
    elif not settled:
        error = "settlement_unproven"
    if status != "ignored" and error == "missing_amount" and (
        not settled or (parsed.is_financial and parsed.amount is None)
    ):
        # Promotions and amount-less confirmations of an earlier transfer carry no ledger fact.
        status, error, ignore_reason = "ignored", None, "no_amount"
    if status != "ignored" and institution == "bibit" and error is None:
        # Hold settled Bibit alerts in Tinjau until real auto-topup wording is verified,
        # so mutual-fund top-ups are never booked as ordinary spending.
        error = "bibit_topup_review_required"
    if status != "ignored" and contradictory and error is None:
        error = "settlement_unproven"
    needs_reading = False
    reading = None
    if status != "ignored" and (error == "settlement_unproven" or (error is None and not direction)):
        # Wording the rules do not recognise is read by the model rather than parked or dropped
        # (read-unrecognised-notifications D1); a stored reading supplies what the rules could not prove.
        error = None
        reading = stored_reading(event, text)
        if reading:
            direction = reading["direction"]
            parsed = read_parsed(parsed, reading)
        else:
            needs_reading = True
    amount = next(iter(amounts)) if len(amounts) == 1 else None
    expected_fact = parsed.amount if institution == "stockbit" and parsed.investment_action else amount
    if status != "ignored" and expected_fact is not None and event.get("expected_amount") is not None:
        try:
            if Decimal(str(event["expected_amount"])) != Decimal(expected_fact):
                error = "conflicting_mobile_amount"
        except InvalidOperation:
            error = "conflicting_mobile_amount"
    hint = event.get("expected_direction")
    mapped_hint = {"out": "expense", "in": "income", "internal": "internal_movement"}.get(hint, hint)
    if status != "ignored" and hint and direction and mapped_hint != direction:
        error = "conflicting_mobile_direction"
    if status != "ignored" and error:
        status = "needs_review"
    return NotificationFacts(
        status=status, error_code=error, text=text, institution=institution,
        amount=amount, currency="IDR", timestamp=timestamp, direction=direction,
        amount_quotes=tuple(dict.fromkeys(amounts.get(amount, []))), parsed=parsed,
        ignore_reason=ignore_reason,
        needs_reading=needs_reading, model_reading=reading,
    )
