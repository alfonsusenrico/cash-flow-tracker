"""What notification wording proves: settlement, failure, refunds, and one-time codes.

The parser and the fact collector both judge text with these rules, so the two layers cannot disagree
(fix-notification-trust D1).
"""
from __future__ import annotations

import re

# Every gap between two cues is bounded, so a long crafted text cannot make the search quadratic.

# Security reminders and one-time codes (D2, D3)

_SECRET = r"(?:PIN|OTP|CVV|CVC|kode|code|password|passcode|kata sandi|sandi)"
_SHARING = (
    r"(?:mem)?(?:beri(?:kan|tahu(?:kan)?)?|bagi(?:kan)?|sebar(?:kan)?)|kasih|(?:meng)?informasikan|infokan|sampaikan|"
    r"me?minta|menanyakan|share|give|tell|disclose|reveal|send|ask(?: for)?|request"
)
_NOT_SHARING = (
    r"(?:jangan(?: pernah)?|mohon (?:tidak|jangan)|tidak (?:akan pernah|pernah|akan)|do not|don['’]t|never|will never)"
    rf"\s+(?:\w+\s+){{0,2}}?(?:{_SHARING})"
)
_NOT_SHARED = (
    r"(?:jangan(?: pernah)?|tidak boleh|do not|don['’]t|never|(?:must|should) not be|must never be)"
    r"\s+(?:di(?:beri(?:kan|tahukan)?|bagi(?:kan)?|sebar(?:kan)?)|shared?|given|disclosed?|revealed?)"
)
_CLAUSE = r"[^\n.!?;,\d]{0,120}"
# A comma continues a reminder only for a list of secrets or of people.
_LIST = (
    rf"(?:,\s*(?:(?:termasuk|bahkan|including|even|dan|atau|and|or)\b|(?:[a-z]+\s+)?{_SECRET}\b){_CLAUSE}){{0,4}}"
)
# A reminder ends at its own sentence or clause and holds no digit, so it can never cover a code.
SECURITY_REMINDER_PATTERN = re.compile(
    rf"\b(?:(?:{_NOT_SHARING}|rahasiakan|jaga kerahasiaan|keep)\b{_CLAUSE}\b{_SECRET}\b{_CLAUSE}"
    rf"|{_SECRET}\b{_CLAUSE}\b(?:bersifat rahasia|{_NOT_SHARED})\b{_CLAUSE})"
    rf"{_LIST}(?=[\n.!?;,]|$)",
    re.I,
)
_POINTS_AT_CODE = re.compile(r"\b(?:ini|tersebut|this|these)\b", re.I)
CODE_WORDING_PATTERN = re.compile(
    r"\b(?:OTP|one[- ]?time (?:password|passcode|code|pin)|verification code|security code|passcode|"
    r"kode (?:verifikasi|akses|keamanan|rahasia|sekali pakai))\b",
    re.I,
)
_CODE_TOKEN = r"(?:[A-Z]-)?\d{4,8}|\d{3}[ -]\d{3}|(?=[A-Z0-9]*\d)(?=[A-Z0-9]*[A-Z])[A-Z0-9]{5,8}"
_LOOSE_CODE_PATTERN = re.compile(rf"(?<![\w.,#/-])(?:{_CODE_TOKEN})(?![\w/-]|[.,]\d)")
_CODE_LABEL = r"(?:PIN|kode|code|password|sandi)"
_LABELLED_CODE_PATTERN = re.compile(
    rf"\b(?i:{_CODE_LABEL})\b(?i:\s+(?:anda|kamu|is|adalah))*\s*:?\s*(?:{_CODE_TOKEN})(?![\w/-]|[.,]\d)"
    rf"|(?<![\w.,#/-])(?:{_CODE_TOKEN})\s+(?i:adalah|is)\s+(?i:(?:your|the)\s+)?(?i:{_CODE_LABEL})\b"
)
# What a number names when it is not a code: an amount, a reference, an account, a phone number or a date.
_NUMBER_LABEL_PATTERN = re.compile(
    r"\b(?:Rp|IDR|ref(?:erensi|erence)?|no|nomor|number|id|order|pesanan|invoice|transaksi|transaction|"
    r"rekening|rek|akun|account|va|kartu|card|berakhir|ending(?: in)?|hubungi|telepon|telp|call|contact|di|at|"
    r"jan\w*|feb\w*|mar\w*|apr\w*|mei|may|jun\w*|jul\w*|agu\w*|aug\w*|sep\w*|o[kc]t\w*|nov\w*|de[sc]\w*)"
    r"\s*[.:#]*\s*$",
    re.I,
)


def without_security_reminders(text: str) -> str:
    return SECURITY_REMINDER_PATTERN.sub(" ", text)


def _has_loose_code(text: str) -> bool:
    return any(not _NUMBER_LABEL_PATTERN.search(text[:match.start()]) for match in _LOOSE_CODE_PATTERN.finditer(text))


def delivers_code(text: str) -> bool:
    """Whether the message hands over a one-time code, which must never be stored."""
    reminders = SECURITY_REMINDER_PATTERN.findall(text)
    judged = without_security_reminders(text)
    if CODE_WORDING_PATTERN.search(judged):
        return True
    completed = proves_completion(judged)
    if _LABELLED_CODE_PATTERN.search(judged) and (reminders or not completed):
        return True
    if not reminders or not _has_loose_code(judged):
        return False
    points_at_code = any(
        _POINTS_AT_CODE.search(match.group(0)) for match in SECURITY_REMINDER_PATTERN.finditer(text)
    )
    return points_at_code or not completed


# Failure (D6)

_NEGATED_SUCCESS = (
    r"(?:\b(?:tidak|tdk|belum|blm|tak|gak|nggak|enggak|ga)\s+"
    r"(?:(?:dapat|bisa|akan|juga|pernah|sepenuhnya|dinyatakan)\s+){0,2}(?:berhasil|sukses)\b"
    r"|\b(?:not|never|cannot|\w+n['’]t)\s+(?:(?:been|yet|be|fully|completed?|processed?)\s+){0,3}"
    r"(?:successful(?:ly)?|succeed(?:ed)?)\b"
    r"|\bunsuccessful(?:ly)?\b)"
)
NEGATED_SUCCESS_PATTERN = re.compile(_NEGATED_SUCCESS, re.I)
NEGATED_SETTLEMENT_PATTERN = re.compile(
    r"\b(?:tidak|tdk|belum|blm|tak|gak|nggak|enggak|ga|gagal)\s+(?:(?:dapat|bisa|akan)\s+)?"
    r"(?:terkirim|dikirim|mengirim|ditransfer|terdebit|diterima|menerima|masuk|dikembalikan|ditambahkan|"
    r"dipindahkan|dibayar|selesai)\b"
    r"|\b(?:not|never|cannot|\w+n['’]t)\s+(?:(?:been|yet|be)\s+){0,2}"
    r"(?:sent|received|paid|spent|completed|credited|refunded|moved|transferred|debited)\b",
    re.I,
)
FAILURE_WORD_PATTERN = re.compile(r"\b(?:gagal|failed)\b", re.I)
_CONDITIONAL_FAILURE_PATTERN = re.compile(
    rf"\b(?:jika|kalau|apabila|bila|if|in case)\b[^\n.!?;,]{{0,120}}?(?:{_NEGATED_SUCCESS}|\b(?:gagal|failed)\b)", re.I,
)


# Completion strong enough to contradict a noise word (D4)

_CONDITIONAL_SUCCESS_PATTERN = re.compile(
    r"\b(?:jika|kalau|apabila|bila|sampai|agar|supaya|if|once|until)\b[^\n.!?;,]{0,120}?"
    r"\b(?:berhasil|sukses|successful(?:ly)?|completed|received|paid)\b",
    re.I,
)
# An order, request or sign-in can succeed before any money moves.
_OTHER_SUCCESS_PATTERN = re.compile(
    r"(?<!pembayaran )(?<!untuk )(?<!transaksi )\b(?:pesanan|order|checkout|permintaan|pengajuan|request|login|verifikasi)"
    r"(?:\s+(?:anda|kamu|telah|sudah|is|was|has been))*\s+(?:berhasil|successful|completed|received)\b"
    r"|\bberhasil\s+(?:diajukan|dibuat|dijadwalkan)\b",
    re.I,
)
COMPLETION_PATTERN = re.compile(
    r"\b(?:berhasil|sukses|successful(?:ly)?|completed|received(?!\s+your)|spent|(?<!be )paid|terdebit|has sent|"
    r"(?:udah|sudah|telah)\s+dikirim|terkirim|telah menerima|mengirimkan dana|"
    r"(?:you['’]ve|you have)\s+(?:moved|sent|transferred)|has been moved|telah memindahkan|telah dipindahkan|"
    r"baru (?:saja|aja) (?:mem)?bayar|match di harga|telah ditambahkan|sudah dapat digunakan|(?:telah|sudah) dikembalikan|"
    r"(?:has been|was) refunded|rdn (?:earning|spending)|(?:pemasukan|pengeluaran) sebesar)\b",
    re.I,
)


def without_negated_settlement(text: str) -> str:
    """The text without phrases that deny success or settlement, so none of them can prove it."""
    return NEGATED_SETTLEMENT_PATTERN.sub(" ", NEGATED_SUCCESS_PATTERN.sub(" ", text))


def proves_completion(text: str) -> bool:
    stated = without_negated_settlement(text)
    for pattern in (_CONDITIONAL_SUCCESS_PATTERN, _OTHER_SUCCESS_PATTERN):
        stated = pattern.sub(" ", stated)
    return bool(COMPLETION_PATTERN.search(stated))


# Refunds (D7)

REFUND_CONTEXT_PATTERN = re.compile(
    r"\b(?:pengembalian\s+dana|dana\s+pengembalian|dikembalikan|refund(?:ed)?)\b", re.I,
)
REFUND_UNSETTLED_PATTERN = re.compile(
    r"\b(?:gagal|failed|pending|tertunda|sedang\s+diproses|lagi\s+memproses|"
    r"ditolak|rejected|diajukan|requested|permintaan\s+pengembalian)\b",
    re.I,
)
# A full stop inside an amount such as "Rp42.500" does not end the sentence.
_WITHIN_SENTENCE = r"(?:[^\n.]|\.(?=\d)){0,200}"
REFUND_SETTLED_PATTERN = re.compile(
    rf"\b(?:pengembalian\s+dana\b{_WITHIN_SENTENCE}\b(?:berhasil|selesai|dikembalikan|ditambahkan|masuk)|"
    r"(?:telah|sudah|berhasil)\s+dikembalikan|"
    r"(?:has\s+been|was)\s+refunded|"
    rf"refund(?:ed)?\b{_WITHIN_SENTENCE}\b(?:successful|completed|berhasil|credited)|"
    r"(?:successful|completed)\s+refund)\b",
    re.I,
)
_REFUND_PROMISE_PATTERN = re.compile(
    r"\bakan\s+(?:segera\s+)?(?:masuk|dikembalikan|ditambahkan)\b|\bwill\s+be\s+(?:credited|refunded|completed)\b", re.I,
)
_ORDER = r"(?:pesanan|order|pembayaran|pembelian|transaksi|transfer|payment|purchase|transaction)"
_ORDER_FAILURE_PATTERN = re.compile(
    r"(?:\b(?:karena|akibat|sebab|untuk|dari|because(?:\s+of)?|due\s+to|for|as)\s+)?(?:\b(?:your|the|a)\s+)?"
    rf"(?:\bfailed\s+{_ORDER}\b"
    rf"|\b{_ORDER}\b(?:(?!\b(?:pengembalian|dikembalikan|refund(?:ed)?|dana)\b)(?:[^\n.]|\.(?=\d))){{0,80}}?"
    rf"(?:{_NEGATED_SUCCESS}|\b(?:gagal|failed|ditolak|rejected)\b))",
    re.I,
)


def refund_statement(text: str) -> str:
    """The text without the failed order a refund names as its reason, and without a promised credit."""
    return _REFUND_PROMISE_PATTERN.sub(" ", _ORDER_FAILURE_PATTERN.sub(" ", text))


def has_refund_context(text: str) -> bool:
    return bool(REFUND_CONTEXT_PATTERN.search(text))


def is_unsettled_refund(text: str) -> bool:
    statement = refund_statement(text)
    return has_refund_context(text) and bool(
        REFUND_UNSETTLED_PATTERN.search(statement) or NEGATED_SUCCESS_PATTERN.search(statement)
    )


def is_settled_refund(text: str) -> bool:
    return not is_unsettled_refund(text) and bool(
        REFUND_SETTLED_PATTERN.search(without_negated_settlement(refund_statement(text)))
    )


def denies_success(text: str) -> bool:
    """Whether the text states that something did not succeed, leaving out advice for when it does not."""
    return bool(NEGATED_SUCCESS_PATTERN.search(_CONDITIONAL_FAILURE_PATTERN.sub(" ", text)))


def is_failure_notice(text: str) -> bool:
    """Whether the text only reports a failure. One beside proof of completion is a contradiction to read."""
    if is_settled_refund(text) or proves_completion(text):
        return False
    return denies_success(text) or bool(FAILURE_WORD_PATTERN.search(text))
