"""Shared bills and the people they are split with (split-bill)."""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal
from uuid import UUID
from zoneinfo import ZoneInfo

from fastapi import APIRouter, Depends, File, Request, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, ConfigDict, Field

from app.core.config import settings
from app.db.pool import db_conn
from app.i18n import current_region
from app.services import split_bill_repayments as repayments
from app.services import split_bills as bills
from app.services import split_people as people
from app.services.auth import get_session_user
from app.services.bill_reading import AMOUNT_LIMIT, CHARGE_LIMIT, LINE_LIMIT, read_bill, reading_unavailable
from app.services.receipts import remove_receipt_file
from app.services.split_bill_messages import bill_messages
from app.services.split_bill_photos import add_photo, delete_photo, get_photo

router = APIRouter(tags=["Split bills"])
CurrentUser = Depends(get_session_user)
MEMBER_LIMIT = 30


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Payment(Strict):
    provider: str = Field(min_length=1, max_length=40)
    number: str = Field(min_length=1, max_length=40)
    holder: str = Field(default="", max_length=60)


class PersonInput(Strict):
    name: str = Field(min_length=1, max_length=60)
    phone: str | None = Field(default=None, max_length=30)
    payments: list[Payment] = Field(default_factory=list, max_length=5)


class ShareInput(Strict):
    person_id: UUID
    weight: int = Field(ge=1, le=99)


class LineInput(Strict):
    name: str = Field(min_length=1, max_length=120)
    quantity: float = Field(ge=0.001, le=99_999)
    amount: int = Field(ge=0, le=AMOUNT_LIMIT)
    # Empty: everyone in the bill shares it.
    shares: list[ShareInput] = Field(default_factory=list, max_length=MEMBER_LIMIT)


class ChargeInput(Strict):
    kind: Literal["tax", "service", "delivery", "discount", "other"]
    label: str = Field(default="", max_length=60)
    amount: int = Field(ge=-AMOUNT_LIMIT, le=AMOUNT_LIMIT)
    spread: Literal["ordered", "equal"]
    included: bool = False


class BillInput(Strict):
    version: int
    title: str = Field(max_length=120)
    bill_date: date
    total: int | None = Field(ge=1, le=AMOUNT_LIMIT)
    payer_person_id: UUID | None
    payments: list[Payment] = Field(max_length=5)
    expense_id: UUID | None
    message_language: Literal["id", "en"]
    member_ids: list[UUID] = Field(max_length=MEMBER_LIMIT)
    lines: list[LineInput] = Field(max_length=LINE_LIMIT)
    charges: list[ChargeInput] = Field(max_length=CHARGE_LIMIT)


class ReadInput(Strict):
    replace: bool = False


class PaidInput(Strict):
    transaction_id: UUID | None = None


def today() -> date:
    return datetime.now(ZoneInfo(settings.tz)).date()


def view(cur, user_id: str, bill_id: str) -> dict:
    return bills.bill_view(cur, user_id, bills.load_bill(cur, user_id, bill_id))


def bill_reader(request: Request):
    return getattr(request.app.state, "bill_reader", None)


@router.get("/split-people")
def get_people(current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        listed = people.list_people(cur, current_user["id"])
        recent = bills.recent_people(cur, current_user["id"])
        conn.commit()
    return {"ok": True, "people": listed, "recent": recent}


@router.post("/split-people")
def post_person(payload: PersonInput, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        person = people.save_person(cur, current_user["id"], None, **payload.model_dump())
        conn.commit()
    return {"ok": True, "person": person}


@router.put("/split-people/{person_id}")
def put_person(person_id: UUID, payload: PersonInput, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        person = people.save_person(cur, current_user["id"], str(person_id), **payload.model_dump())
        conn.commit()
    return {"ok": True, "person": person}


@router.delete("/split-people/{person_id}")
def delete_person(person_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        people.remove_person(cur, current_user["id"], str(person_id))
        conn.commit()
    return {"ok": True}


@router.get("/split-bills")
def get_bills(request: Request, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        listed = [bills.bill_summary(bill) for bill in bills.load_bills(cur, current_user["id"])]
    return {"ok": True, "bills": listed, "can_read_photos": not reading_unavailable(bill_reader(request))}


@router.post("/split-bills")
def post_bill(current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        bill = view(cur, current_user["id"], bills.create_bill(cur, current_user["id"], today()))
        conn.commit()
    return {"ok": True, "bill": bill}


@router.get("/split-bills/{bill_id}")
def get_bill(bill_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        return {"ok": True, "bill": view(cur, current_user["id"], str(bill_id))}


@router.put("/split-bills/{bill_id}")
def put_bill(bill_id: UUID, payload: BillInput, current_user: dict = CurrentUser):
    values = payload.model_dump(mode="json")
    with db_conn() as conn, conn.cursor() as cur:
        bills.save_bill(cur, current_user["id"], str(bill_id), values)
        bill = view(cur, current_user["id"], str(bill_id))
        conn.commit()
    return {"ok": True, "bill": bill}


@router.delete("/split-bills/{bill_id}")
def delete_bill(bill_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        paths = bills.delete_bill(cur, current_user["id"], str(bill_id))
        conn.commit()
    for path in paths:
        remove_receipt_file(path)
    return {"ok": True}


@router.post("/split-bills/{bill_id}/photos")
def post_photo(bill_id: UUID, file: UploadFile = File(...), current_user: dict = CurrentUser):
    raw = file.file.read(settings.receipt_max_mb * 1024 * 1024 + 1)
    return {"ok": True, "photo": add_photo(str(current_user["id"]), str(bill_id), raw)}


@router.get("/split-bills/{bill_id}/photos/{photo_id}")
def read_photo(bill_id: UUID, photo_id: UUID, current_user: dict = CurrentUser):
    return FileResponse(get_photo(str(current_user["id"]), str(bill_id), str(photo_id)), media_type="image/webp",
                        headers={"Cache-Control": "private, no-store"})


@router.delete("/split-bills/{bill_id}/photos/{photo_id}")
def remove_photo(bill_id: UUID, photo_id: UUID, current_user: dict = CurrentUser):
    delete_photo(str(current_user["id"]), str(bill_id), str(photo_id))
    return {"ok": True}


@router.post("/split-bills/{bill_id}/read")
async def post_read(bill_id: UUID, payload: ReadInput, request: Request, current_user: dict = CurrentUser):
    from app.services.notification_processing import database_operation

    user_id = str(current_user["id"])
    await read_bill(user_id, str(bill_id), bill_reader(request), replace=payload.replace, today=today())

    def reload() -> dict:
        with db_conn() as conn, conn.cursor() as cur:
            return view(cur, user_id, str(bill_id))

    return {"ok": True, "bill": await database_operation(reload)}


@router.get("/split-bills/{bill_id}/messages")
def get_messages(bill_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        bill = bills.load_bill(cur, current_user["id"], str(bill_id))
    return {"ok": True, **bill_messages(bill, current_region())}


@router.post("/split-bills/{bill_id}/members/{person_id}/opened")
def post_opened(bill_id: UUID, person_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        bills.mark_opened(cur, current_user["id"], str(bill_id), str(person_id))
        conn.commit()
    return {"ok": True}


@router.get("/split-bills/{bill_id}/repayments")
def get_repayments(bill_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        bill = bills.load_bill(cur, current_user["id"], str(bill_id))
        return {"ok": True, "suggestions": repayments.suggestions(cur, current_user["id"], bill),
                "expenses": repayments.expense_options(cur, current_user["id"], bill)}


@router.post("/split-bills/{bill_id}/members/{person_id}/paid")
def post_paid(bill_id: UUID, person_id: UUID, payload: PaidInput, current_user: dict = CurrentUser):
    transaction_id = str(payload.transaction_id) if payload.transaction_id else None
    with db_conn() as conn, conn.cursor() as cur:
        repayments.mark_paid(cur, str(current_user["id"]), str(bill_id), str(person_id), transaction_id)
        bill = view(cur, current_user["id"], str(bill_id))
        conn.commit()
    return {"ok": True, "bill": bill}


@router.delete("/split-bills/{bill_id}/members/{person_id}/paid")
def delete_paid(bill_id: UUID, person_id: UUID, current_user: dict = CurrentUser):
    with db_conn() as conn, conn.cursor() as cur:
        repayments.unmark_paid(cur, str(current_user["id"]), str(bill_id), str(person_id))
        bill = view(cur, current_user["id"], str(bill_id))
        conn.commit()
    return {"ok": True, "bill": bill}
