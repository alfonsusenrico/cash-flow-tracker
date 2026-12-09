import re
from dataclasses import asdict, dataclass
from typing import Any


@dataclass
class ParsedNotification:
    is_financial: bool
    event_class: str  # "expense", "income", "transfer", "noise"
    amount: int | None
    currency: str
    direction: str | None  # "in", "out", "internal"
    source_pocket: str | None
    target_pocket: str | None
    counterparty: str | None
    category_hint: str | None
    confidence: float
    raw_title: str | None
    raw_text: str
    package_name: str
    symbol: str | None = None
    instrument_symbol: str | None = None
    lots: int | None = None
    units: float | None = None
    price_per_unit: int | None = None
    investment_action: str | None = None  # "buy" or "sell"
    # The counterparty is necessarily another account of the owner (e.g. an RDN top-up).
    own_account_transfer: bool = False
    # Money arriving in the securities fund account (RDN); bank and broker may both report it.
    rdn_deposit: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _clean_amount(raw: str) -> int | None:
    if not raw:
        return None
    # Remove dots, commas, 'IDR', 'Rp', spaces
    cleaned = raw.replace("IDR", "").replace("Rp", "").replace(" ", "").strip()
    # Handle decimals (e.g. 500,000.00 or 500.000,00)
    if "," in cleaned and "." in cleaned:
        if cleaned.rfind(".") > cleaned.rfind(","):
            # 500,000.00
            cleaned = cleaned.split(".")[0].replace(",", "")
        else:
            # 500.000,00
            cleaned = cleaned.split(",")[0].replace(".", "")
    elif "." in cleaned:
        parts = cleaned.split(".")
        if len(parts[-1]) == 2:  # cents e.g. 500000.00
            cleaned = "".join(parts[:-1])
        else:  # thousand separator e.g. 500.000
            cleaned = cleaned.replace(".", "")
    elif "," in cleaned:
        parts = cleaned.split(",")
        if len(parts[-1]) == 2:  # cents e.g. 500000,00
            cleaned = "".join(parts[:-1])
        else:
            cleaned = cleaned.replace(",", "")

    try:
        return int(cleaned)
    except ValueError:
        return None

# 1b. Settled Refund Patterns (checked before outgoing payment patterns because refund alerts often quote
# the original payment, e.g. "Pengembalian dana sebesar Rp42.500 berhasil" + "Pembayaran sebesar Rp42.500 ke ... telah dikembalikan.")
REFUND_CONTEXT_PATTERN = re.compile(
    r"\b(?:pengembalian\s+dana|dana\s+pengembalian|dikembalikan|refund(?:ed)?)\b",
    re.IGNORECASE,
)
REFUND_UNSETTLED_PATTERN = re.compile(
    r"\b(?:gagal|failed|pending|tertunda|sedang\s+diproses|lagi\s+memproses|"
    r"ditolak|rejected|diajukan|requested|permintaan\s+pengembalian)\b",
    re.IGNORECASE,
)
REFUND_SETTLED_PATTERN = re.compile(
    r"\b(?:pengembalian\s+dana\b[^\n.]*\b(?:berhasil|selesai|dikembalikan|ditambahkan|masuk)|"
    r"(?:telah|sudah|berhasil)\s+dikembalikan|"
    r"(?:has\s+been|was)\s+refunded|"
    r"refund(?:ed)?\b[^\n.]*\b(?:successful|completed|berhasil|credited)|"
    r"(?:successful|completed)\s+refund)\b",
    re.IGNORECASE,
)
REFUND_PAYMENT_ID_PATTERN = re.compile(
    r"Pembayaran\s+(?:sebesar\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+(?:ke|di)\s+(?P<merchant>[^\.\n]+?)\s+(?:telah|sudah|berhasil)\s+dikembalikan",
    re.IGNORECASE,
)
REFUND_PAYMENT_EN_PATTERN = re.compile(
    r"(?:Your\s+)?payment\s+of\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+(?:to|at)\s+(?P<merchant>[^\.\n]+?)\s+(?:has\s+been|was)\s+refunded",
    re.IGNORECASE,
)
REFUND_GENERIC_ID_PATTERN = re.compile(
    r"(?:Pengembalian\s+dana|Dana\s+pengembalian)\s+(?:sebesar\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+(?:dari|untuk)\s+(?P<merchant>[^\.\n]+?))?\s+(?:berhasil|telah\s+dikembalikan|sudah\s+dikembalikan|selesai)",
    re.IGNORECASE,
)
REFUND_GENERIC_EN_PATTERN = re.compile(
    r"Refund\s+(?:of\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+from\s+(?P<merchant>[^\.\n]+?))?\s+(?:was\s+successful|is\s+successful|completed|has\s+been\s+(?:credited|refunded))",
    re.IGNORECASE,
)


def _clean_refund_merchant(raw: str | None) -> str:
    cleaned = (raw or "").strip()
    cleaned = re.sub(
        r"(?i)\s*(?:telah\s+dikembalikan|sudah\s+dikembalikan|berhasil\s+dikembalikan|berhasil|"
        r"has\s+been\s+refunded|was\s+refunded|was\s+successful|ke\s+shopeepay(?:-mu)?|to\s+your\b.*).*$",
        "",
        cleaned,
    ).strip(" .,-:")
    return cleaned or "Refund"


# 2. Bank Jago Pocket Transfers & Payments
# 2a. Dual-Pocket Move: "Rp500.000 has been moved from your Main Pocket Pocket to your GoPay Tabungan Pocket."
# "You've moved Rp350.000 from My Emergency Fund Pocket to your Subscriptions Pocket."
JAGO_DUAL_POCKET_PATTERN = re.compile(
    r"(?:You(?:\x27ve|\s+have)\s+moved|Kamu(?:\s+telah)?\s+memindahkan\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+has been moved|\s+telah dipindahkan)?\s+(?:from(?:\s+your)?|dari)\s+(?P<source>.+?)\s+(?:Pocket|Kantong)\s+(?:to(?:\s+your)?|ke)\s+(?P<target>.+?)\s+(?:Pocket|Kantong)",
    re.IGNORECASE,
)
JAGO_POCKET_PATTERN = JAGO_DUAL_POCKET_PATTERN

# 2b. Single-Pocket Outbound: "You've moved Rp500.000 out of your My Emergency Fund Pocket."
JAGO_OUT_POCKET_PATTERN = re.compile(
    r"(?:You(?:\x27ve|\s+have)\s+moved|Kamu(?:\s+telah)?\s+memindahkan\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+has been moved|\s+telah dipindahkan)?\s+(?:out of(?:\s+your)?|keluar dari)\s+(?P<source>.+?)\s+(?:Pocket|Kantong)",
    re.IGNORECASE,
)

# The single-pocket rules imply the main pocket for the unnamed end, which only a move says; other
# verbs such as "added into" name no source and are left to the model (read-unrecognised-notifications D4).
MOVE_VERB_PATTERN = re.compile(r"\b(?:moved|memindahkan|dipindahkan)\b", re.I)

# 2c. Single-Pocket Inbound: "You've moved Rp500.000 into your Tabungan Pocket."
JAGO_IN_POCKET_PATTERN = re.compile(
    r"(?:You(?:\x27ve|\s+have)\s+moved|Kamu(?:\s+telah)?\s+memindahkan\s+)?(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+has been moved|\s+telah dipindahkan)?\s+(?:into(?:\s+your)?|ke dalam|ke)\s+(?P<target>.+?)\s+(?:Pocket|Kantong)",
    re.IGNORECASE,
)

# 2d. Bank Jago Payment / Card Expense:
# "You've paid Rp327.708 to Netflix"
# "Payment of Rp327.708 to Midtrans using Subscriptions Pocket was successful."
# "Pembayaran sebesar Rp327.708 ke Netflix berhasil"
JAGO_PAYMENT_WITH_POCKET_PATTERN = re.compile(
    r"(?:You(?:\x27ve|\s+have)\s+(?:paid|spent)|Kamu(?:\s+telah)?\s+membayar|Payment of|Pembayaran sebesar)\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+(?:to|at|ke)\s+(?P<merchant>.+?)\s+(?:using|from|menggunakan|dari)\s+(?:your\s+)?(?:kantong\s+)?(?P<pocket>.+?)(?:\s+(?:pocket|kantong))?(?:\s+was\s+successful|\s+berhasil|\.|\s*$)",
    re.IGNORECASE,
)
JAGO_PAYMENT_SIMPLE_PATTERN = re.compile(
    r"(?:You(?:\x27ve|\s+have)\s+(?:paid|spent)|Kamu(?:\s+telah)?\s+membayar|Payment of|Pembayaran sebesar)\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+(?:to|at|ke)\s+(?P<merchant>[^\.\n]+))?",
    re.IGNORECASE,
)

# 2e. Bank Jago transfer to another bank account (observed 2026-09-30)
# "You've transferred Rp625.000 to RAKA PURNAM. Need help? Contact Tanya Jago at 1500 746."
JAGO_TRANSFER_OUT_PATTERN = re.compile(
    r"You(?:\x27ve|\s+have)\s+transferred\s+(?:Rp|IDR)\s*(?P<amount>[\d\.,]+)\s+to\s+(?P<recipient>.+?)(?:\.\s|\.$|\s+Need help)",
    re.IGNORECASE,
)

# 3. Bank Jago Incoming Transfer
# "Raka Purnama has sent Rp500.050 to you. Need help? Contact Tanya Jago at 1500 746."
JAGO_INBOUND_PATTERN = re.compile(
    r"(?P<sender>.+?)\s+has sent\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+to you",
    re.IGNORECASE,
)

# 4. GoPay Outbound Transfer
# "Rp500.000 udah dikirim ke BCA RAKA PURNAM."
GOPAY_OUTBOUND_PATTERN = re.compile(
    r"(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+udah dikirim ke\s+(?P<bank>\w+)\s+(?P<recipient>.+?)\.",
    re.IGNORECASE,
)

# 5. GoPay Inbound Deposit
# "Anda telah menerima Tabungan by Jago sebanyak Rp500.000."
GOPAY_INBOUND_PATTERN = re.compile(
    r"menerima\s+(?P<source>.+?)\s+sebanyak\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)",
    re.IGNORECASE,
)

# 6. GoPay Transfer Confirmed
# "Kamu berhasil transfer ke TABUNGAN BY JAGO"
GOPAY_TRANSFER_CONFIRMED_PATTERN = re.compile(
    r"berhasil transfer ke\s+(?P<target>.+)",
    re.IGNORECASE,
)

# 7. BCA mobile Inbound
# "Financial Diary: Pemasukan sebesar IDR 500,000.00 dari ***PET **AK ***GSA di kategori Transfer Rekening."
BCA_INBOUND_ID_PATTERN = re.compile(
    r"Pemasukan sebesar\s+(?:IDR|Rp)\s*(?P<amount>[\d\.,]+)(?:\s+dari\s+(?P<sender>.+?))?\s+di kategori\s+(?P<category>[^\.]+)",
    re.IGNORECASE,
)

# 8. myBCA Inbound (English)
# "You received IDR 500,000.00 from ***PET **AK ***GSA at Account Transfer category."
BCA_INBOUND_EN_PATTERN = re.compile(
    r"You received\s+(?:IDR|Rp)\s*(?P<amount>[\d\.,]+)(?:\s+from\s+(?P<sender>.+?))?\s+at\s+(?P<category>.+?)\s+category",
    re.IGNORECASE,
)

# 9. BCA mobile Outbound
# "Financial Diary: Pengeluaran sebesar IDR 500,000.00 di kategori Pembayaran."
BCA_OUTBOUND_ID_PATTERN = re.compile(
    r"Pengeluaran sebesar\s+(?:IDR|Rp)\s*(?P<amount>[\d\.,]+)\s+di kategori\s+(?P<category>[^\.]+)",
    re.IGNORECASE,
)

# 10. myBCA Outbound (English)
# "You spent IDR 500,000.00 at Payment."
BCA_OUTBOUND_EN_PATTERN = re.compile(
    r"You spent\s+(?:IDR|Rp)\s*(?P<amount>[\d\.,]+)\s+at\s+(?P<category>[^\.]+)",
    re.IGNORECASE,
)

# 11. ShopeePay Inbound BI-Fast
# "RAKA PURNAMA mengirimkan dana sebesar Rp500.000 ke ShopeePay-mu melalui BI-Fast."
SHOPEEPAY_INBOUND_PATTERN = re.compile(
    r"(?P<sender>.+?)\s+mengirimkan dana sebesar\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+ke ShopeePay-mu",
    re.IGNORECASE,
)

# 11b. ShopeePay Inbound Top-Up (Indonesian & English)
# "Pengisian saldo sebesar Rp7.490.557 telah ditambahkan ke ShopeePay-mu. Saldo saat ini sebesar Rp7.491.557."
# "Your Top up request of Rp7.490.557 is successful and your current balance is Rp7.491.557."
SHOPEEPAY_TOPUP_ID_PATTERN = re.compile(
    r"Pengisian saldo sebesar\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+telah ditambahkan ke ShopeePay-mu",
    re.IGNORECASE,
)
SHOPEEPAY_TOPUP_EN_PATTERN = re.compile(
    r"Top\s*up request of\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+is successful",
    re.IGNORECASE,
)

# 12. Stockbit Stock Order Match (Buying / Selling)
# "Pembelian 4 lot BBRI match di harga Rp3.340" or "Penjualan 10 lot BBRI match di harga Rp3.340"
# 12b. Stockbit deposit confirmation, hours after the bank transfer settles (observed 2026-09-30)
# Title "Deposit Berhasil", text "Dana kamu senilai Rp225,180 sudah dapat digunakan"
STOCKBIT_DEPOSIT_PATTERN = re.compile(
    r"Dana kamu senilai\s+(?:Rp|IDR)\s*(?P<amount>[\d\.,]+)\s+sudah dapat digunakan",
    re.IGNORECASE,
)

STOCKBIT_MATCH_PATTERN = re.compile(
    r"(?P<action>Pembelian|Penjualan|Beli|Jual)\s+(?P<lots>[\d\.,]+)\s+lot\s+(?P<symbol>[A-Za-z0-9]+)\s+match\s+di\s+harga\s+(?:Rp|IDR)?\s*(?P<price>[\d\.,]+)",
    re.IGNORECASE,
)

# 13. QRIS Payment / Transfer
# "Transfer QRIS Rp 50.000 berhasil" or "Transfer QRIS Rp 50.000 ke Kopi Kenangan berhasil"
QRIS_PATTERN = re.compile(
    r"(?:Transfer\s+)?QRIS\s+(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)(?:\s+ke\s+(?P<merchant>.+?))?\s+berhasil",
    re.IGNORECASE,
)

# 14. Debit / Top Up
# "Rp 25.000 terdebit untuk GoPay Top Up" or "Rp50.000 terdebit"
DEBIT_PATTERN = re.compile(
    r"(?:Rp|IDR)?\s*(?P<amount>[\d\.,]+)\s+terdebit(?:\s+untuk\s+(?P<target>.+))?",
    re.IGNORECASE,
)



BCA_TRANSFER_CATEGORIES = {"account transfer", "transfer rekening"}

# myBCA RDN (securities fund account, Rekening Dana Nasabah) movements.
# "RDN earning of IDR 225,180.00 at Account Transfer category."  (observed 2026-09-29)
# "RDN spending of IDR ... at ... category."  (assumed outgoing wording; not yet observed)
BCA_RDN_PATTERN = re.compile(
    r"\bRDN\s+(?P<kind>earning|spending)\s+of\s+(?:IDR|Rp)\s*(?P<amount>[\d\.,]+)\s+at\s+(?P<category>.+?)\s+category",
    re.IGNORECASE,
)


def _bca_category_hint(category: str, *, outgoing: bool) -> str:
    """myBCA files account-to-account transfers under a generic transfer category."""
    cleaned = category.strip()
    if cleaned.casefold() in BCA_TRANSFER_CATEGORIES:
        return "Transfer Keluar" if outgoing else "Transfer Masuk"
    return cleaned


def parse_notification(
    package_name: str,
    title: str | None,
    body_text: str | None,
    big_text: str | None = None,
) -> ParsedNotification:
    """
    Deterministically parses a financial notification into structured transaction fields.
    Zero-information loss: preserves raw title, full message, and assigns confidence score.
    """
    raw_content = (big_text if big_text and len(big_text.strip()) > 0 else (body_text or "")).strip()
    full_text = f"{title or ''} {raw_content}".strip()
    clean_package = package_name.strip()

    # Step 1: Discard Empty
    if not raw_content and not title:
        return ParsedNotification(
            is_financial=False,
            event_class="noise",
            amount=None,
            currency="IDR",
            direction=None,
            source_pocket=None,
            target_pocket=None,
            counterparty=None,
            category_hint=None,
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 1b: Settled Refunds (before outgoing payment rules so quoted "Pembayaran"/"Payment" never parses as expense)
    has_refund_context = bool(REFUND_CONTEXT_PATTERN.search(full_text))
    if has_refund_context and not REFUND_UNSETTLED_PATTERN.search(full_text):
        for pattern in (
            REFUND_PAYMENT_ID_PATTERN,
            REFUND_PAYMENT_EN_PATTERN,
            REFUND_GENERIC_ID_PATTERN,
            REFUND_GENERIC_EN_PATTERN,
        ):
            m_refund = pattern.search(raw_content) or pattern.search(full_text)
            if m_refund:
                amt = _clean_amount(m_refund.group("amount"))
                merchant = _clean_refund_merchant(m_refund.groupdict().get("merchant"))
                return ParsedNotification(
                    is_financial=True,
                    event_class="income",
                    amount=amt,
                    currency="IDR",
                    direction="in",
                    source_pocket=None,
                    target_pocket=None,
                    counterparty=merchant,
                    category_hint="Refund",
                    confidence=0.98,
                    raw_title=title,
                    raw_text=raw_content,
                    package_name=clean_package,
                )

    # Step 2: Bank Jago Pocket Transfers
    # 2a. Dual-Pocket Movement
    m = JAGO_DUAL_POCKET_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        src = m.group("source").strip()
        tgt = m.group("target").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="transfer",
            amount=amt,
            currency="IDR",
            direction="internal",
            source_pocket=src,
            target_pocket=tgt,
            counterparty=f"{src} → {tgt}",
            category_hint="Internal Movement",
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # 2b. Single-Pocket Outbound ("out of your <Pocket> Pocket")
    m = JAGO_OUT_POCKET_PATTERN.search(raw_content)
    if m and MOVE_VERB_PATTERN.search(raw_content):
        amt = _clean_amount(m.group("amount"))
        src = m.group("source").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="transfer",
            amount=amt,
            currency="IDR",
            direction="internal",
            source_pocket=src,
            target_pocket="Kantong Utama",
            counterparty=f"{src} → Kantong Utama",
            category_hint="Internal Movement",
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # 2c. Single-Pocket Inbound ("into your <Pocket> Pocket")
    m = JAGO_IN_POCKET_PATTERN.search(raw_content)
    if m and MOVE_VERB_PATTERN.search(raw_content):
        amt = _clean_amount(m.group("amount"))
        tgt = m.group("target").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="transfer",
            amount=amt,
            currency="IDR",
            direction="internal",
            source_pocket="Kantong Utama",
            target_pocket=tgt,
            counterparty=f"Kantong Utama → {tgt}",
            category_hint="Internal Movement",
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # 2d. Bank Jago Payment / Card Expense
    if "jago" in clean_package.lower() and not has_refund_context:
        m_transfer = JAGO_TRANSFER_OUT_PATTERN.search(raw_content)
        if m_transfer:
            return ParsedNotification(
                is_financial=True,
                event_class="expense",
                amount=_clean_amount(m_transfer.group("amount")),
                currency="IDR",
                direction="out",
                source_pocket=None,
                target_pocket=None,
                counterparty=m_transfer.group("recipient").strip(),
                category_hint="Transfer Keluar",
                confidence=0.98,
                raw_title=title,
                raw_text=raw_content,
                package_name=clean_package,
            )

        m_pocket = JAGO_PAYMENT_WITH_POCKET_PATTERN.search(raw_content)
        if m_pocket:
            amt = _clean_amount(m_pocket.group("amount"))
            raw_merchant = m_pocket.group("merchant").strip()
            clean_merchant = re.sub(
                r"(?i)\s*(?:Need help\?.*|Contact Tanya Jago.*|was successful|berhasil|\.).*$",
                "",
                raw_merchant,
            ).strip()
            pocket = m_pocket.group("pocket").strip()
            return ParsedNotification(
                is_financial=True,
                event_class="expense",
                amount=amt,
                currency="IDR",
                direction="out",
                source_pocket=pocket,
                target_pocket=None,
                counterparty=clean_merchant or "Bank Jago",
                category_hint="Tagihan & Utilitas",
                confidence=0.98,
                raw_title=title,
                raw_text=raw_content,
                package_name=clean_package,
            )

        m_simple = JAGO_PAYMENT_SIMPLE_PATTERN.search(raw_content)
        if m_simple:
            amt = _clean_amount(m_simple.group("amount"))
            raw_merchant = (m_simple.group("merchant") or "Bank Jago Payment").strip()
            clean_merchant = re.sub(
                r"(?i)\s*(?:Need help\?.*|Contact Tanya Jago.*|was successful|berhasil|\.).*$",
                "",
                raw_merchant,
            ).strip()
            return ParsedNotification(
                is_financial=True,
                event_class="expense",
                amount=amt,
                currency="IDR",
                direction="out",
                source_pocket=None,
                target_pocket=None,
                counterparty=clean_merchant or "Bank Jago",
                category_hint="Tagihan & Utilitas",
                confidence=0.95,
                raw_title=title,
                raw_text=raw_content,
                package_name=clean_package,
            )

    # Step 3: Bank Jago Inbound
    m = JAGO_INBOUND_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        sender = m.group("sender").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty=sender,
            category_hint="Transfer Masuk",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 4: GoPay Outbound Transfer
    m = GOPAY_OUTBOUND_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        bank = m.group("bank").strip()
        recipient = m.group("recipient").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="expense",
            amount=amt,
            currency="IDR",
            direction="out",
            source_pocket=None,
            target_pocket=None,
            counterparty=f"{bank} {recipient}",
            category_hint="Transfer Keluar",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 5: GoPay Inbound Deposit
    m = GOPAY_INBOUND_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        src = m.group("source").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty=src,
            category_hint="Internal Movement",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 6: GoPay Transfer Confirmed
    m = GOPAY_TRANSFER_CONFIRMED_PATTERN.search(raw_content)
    if m:
        tgt = m.group("target").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="transfer",
            amount=None,  # amount was in the earlier notification
            currency="IDR",
            direction="internal",
            source_pocket=None,
            target_pocket=None,
            counterparty=tgt,
            category_hint="Internal Movement",
            confidence=0.90,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 6b: myBCA RDN movement. By regulation an RDN only exchanges money with the investor's
    # own bank accounts and the broker, so an "Account Transfer" here is a transfer between owned accounts.
    m = BCA_RDN_PATTERN.search(raw_content)
    if m:
        incoming = m.group("kind").lower() == "earning"
        category = m.group("category").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="income" if incoming else "expense",
            amount=_clean_amount(m.group("amount")),
            currency="IDR",
            direction="in" if incoming else "out",
            source_pocket=None if incoming else "RDN",
            target_pocket="RDN" if incoming else None,
            counterparty="BCA RDN",
            category_hint=_bca_category_hint(category, outgoing=not incoming),
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
            own_account_transfer=category.casefold() in BCA_TRANSFER_CATEGORIES,
            rdn_deposit=incoming,
        )

    # Step 7: BCA Inbound (ID)
    m = BCA_INBOUND_ID_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        sender_raw = m.group("sender")
        sender = sender_raw.strip() if sender_raw else "BCA"
        cat = _bca_category_hint(m.group("category"), outgoing=False)
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty=sender,
            category_hint=cat,
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 8: BCA Inbound (EN)
    m = BCA_INBOUND_EN_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        sender_raw = m.group("sender")
        sender = sender_raw.strip() if sender_raw else "BCA"
        cat = _bca_category_hint(m.group("category"), outgoing=False)
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty=sender,
            category_hint=cat,
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 9: BCA Outbound (ID)
    m = BCA_OUTBOUND_ID_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        cat = _bca_category_hint(m.group("category"), outgoing=True)
        return ParsedNotification(
            is_financial=True,
            event_class="expense",
            amount=amt,
            currency="IDR",
            direction="out",
            source_pocket=None,
            target_pocket=None,
            counterparty="BCA Payment",
            category_hint=cat,
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 10: BCA Outbound (EN)
    m = BCA_OUTBOUND_EN_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        cat = _bca_category_hint(m.group("category"), outgoing=True)
        return ParsedNotification(
            is_financial=True,
            event_class="expense",
            amount=amt,
            currency="IDR",
            direction="out",
            source_pocket=None,
            target_pocket=None,
            counterparty="BCA Payment",
            category_hint=cat,
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 11: ShopeePay Inbound BI-Fast & Top-Up
    m = SHOPEEPAY_INBOUND_PATTERN.search(raw_content)
    if m:
        amt = _clean_amount(m.group("amount"))
        sender = m.group("sender").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty=sender,
            category_hint="Transfer Masuk",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    m_topup = SHOPEEPAY_TOPUP_ID_PATTERN.search(raw_content) or SHOPEEPAY_TOPUP_EN_PATTERN.search(raw_content)
    if m_topup:
        amt = _clean_amount(m_topup.group("amount"))
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=amt,
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty="ShopeePay Top Up",
            category_hint="Transfer Masuk",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 12a: Stockbit deposit into the RDN. An RDN only receives money from the owner's own
    # accounts, so this is a transfer between owned accounts.
    m = STOCKBIT_DEPOSIT_PATTERN.search(raw_content) or STOCKBIT_DEPOSIT_PATTERN.search(full_text)
    if m and "stockbit" in clean_package.lower():
        return ParsedNotification(
            is_financial=True,
            event_class="income",
            amount=_clean_amount(m.group("amount")),
            currency="IDR",
            direction="in",
            source_pocket=None,
            target_pocket=None,
            counterparty="Stockbit RDN",
            category_hint="Transfer Masuk",
            confidence=0.98,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
            own_account_transfer=True,
            rdn_deposit=True,
        )

    # Step 12: Stockbit Stock Order Match (Buying / Selling)
    m = STOCKBIT_MATCH_PATTERN.search(raw_content) or STOCKBIT_MATCH_PATTERN.search(full_text)
    if m:
        action = m.group("action").lower()
        lots = _clean_amount(m.group("lots")) or 0
        symbol = m.group("symbol").upper()
        price = _clean_amount(m.group("price")) or 0
        total_amount = lots * 100 * price
        is_buy = action.startswith("pembelian") or action.startswith("beli")
        inst_symbol = f"{symbol}.JK" if not symbol.endswith(".JK") else symbol
        return ParsedNotification(
            is_financial=True,
            event_class="expense" if is_buy else "income",
            amount=total_amount,
            currency="IDR",
            direction="out" if is_buy else "in",
            source_pocket=None,
            target_pocket=None,
            counterparty=f"Stockbit {symbol} ({m.group('lots')} lot @ Rp{m.group('price')})",
            category_hint="Investasi",
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
            symbol=symbol,
            instrument_symbol=inst_symbol,
            lots=lots,
            units=float(lots * 100),
            price_per_unit=price,
            investment_action="buy" if is_buy else "sell",
        )

    # Step 13: QRIS Payment / Transfer
    m = None if has_refund_context else (QRIS_PATTERN.search(raw_content) or QRIS_PATTERN.search(full_text))
    if m:
        amt = _clean_amount(m.group("amount"))
        merchant = (m.group("merchant") or "QRIS Merchant").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="expense",
            amount=amt,
            currency="IDR",
            direction="out",
            source_pocket=None,
            target_pocket=None,
            counterparty=merchant,
            category_hint="Pembayaran QRIS",
            confidence=1.0,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Step 14: Debit / Top Up
    m = None if has_refund_context else (DEBIT_PATTERN.search(raw_content) or DEBIT_PATTERN.search(full_text))
    if m:
        amt = _clean_amount(m.group("amount"))
        target = (m.group("target") or "").strip()
        return ParsedNotification(
            is_financial=True,
            event_class="expense",
            amount=amt,
            currency="IDR",
            direction="out",
            source_pocket=None,
            target_pocket=None,
            counterparty=target or "Debit",
            category_hint="Pengeluaran",
            confidence=0.95,
            raw_title=title,
            raw_text=raw_content,
            package_name=clean_package,
        )

    # Generic Fallback: Could not determine deterministic pattern -> Strict Whitelist Rejection
    return ParsedNotification(
        is_financial=False,
        event_class="noise",
        amount=None,
        currency="IDR",
        direction=None,
        source_pocket=None,
        target_pocket=None,
        counterparty=None,
        category_hint=None,
        confidence=0.1,
        raw_title=title,
        raw_text=raw_content,
        package_name=clean_package,
    )
