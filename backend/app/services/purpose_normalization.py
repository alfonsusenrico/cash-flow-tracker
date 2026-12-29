"""Strict schema and validation for classifying the owner's free-text purpose answer.

The model chooses the category and pillar and may point out the merchant. The name is always the owner's own
text (ask-less-and-keep-names D2), so the model's description is not used.
"""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from app.services.kakeibo import Pillar
from app.services.notification_context import restore_owner_names
from app.services.prompt_language import INDONESIAN_VERSIONS, PURPOSE_NORMALIZATION


PURPOSE_PROMPT_VERSION = INDONESIAN_VERSIONS[PURPOSE_NORMALIZATION]


class PurposeNormalization(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    merchant: str | None = Field(max_length=120)
    description: str = Field(min_length=1, max_length=160)
    category_id: UUID | None
    kakeibo: Pillar | None
    offset_category_id: UUID | None
    confidence: float = Field(ge=0, le=1)


class InvalidNormalization(ValueError):
    pass


def _folded(value: str) -> str:
    return " ".join(value.casefold().split())


def validate_normalization(
    result: PurposeNormalization,
    context: dict,
    direction: str,
    *,
    raw_text: str,
    redacted_spans: list[str] | tuple[str, ...] = (),
) -> dict:
    """Checked values to apply; raises InvalidNormalization for any reference outside the context.

    A merchant counts only when the owner typed it; one the model completed or corrected is left out.
    """
    merchant = restore_owner_names(
        " ".join((result.merchant or "").split()) or None,
        redacted_spans,
        raw_source=raw_text,
        fallback=None,
        max_length=120,
    )
    if merchant and _folded(merchant) not in _folded(raw_text):
        merchant = None
    categories = {str(row["id"]): row for row in context["categories"]}
    category_id = str(result.category_id) if result.category_id else None
    if category_id and category_id not in categories:
        raise InvalidNormalization("invalid_category")
    if direction == "income" and result.kakeibo is not None:
        raise InvalidNormalization("income_pillar")
    offset_id = str(result.offset_category_id) if result.offset_category_id else None
    if offset_id:
        eligible = {str(row["id"]) for row in context.get("offset_categories", [])}
        if not category_id or not categories[category_id].get("offsets_spending") or offset_id not in eligible:
            raise InvalidNormalization("invalid_offset")
    return {
        "merchant": merchant, "name": raw_text, "category_id": category_id,
        "kakeibo_type": result.kakeibo if direction == "expense" and category_id else None,
        "offset_category_id": offset_id,
    }
