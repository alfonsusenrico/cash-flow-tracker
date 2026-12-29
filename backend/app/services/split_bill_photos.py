"""Photos of a shared bill: stored upright without metadata, private, and deleted after 30 days (split-bill D3, D8)."""

from __future__ import annotations

import io
from pathlib import Path
from uuid import uuid4

from PIL import Image, ImageOps, UnidentifiedImageError

from app.core.config import settings
from app.db.pool import db_conn
from app.errors import ErrorCode, api_error
from app.services.receipts import remove_receipt_file, store_receipt

PHOTO_LIMIT = 5
PHOTO_MAX_SIDE = 2200
PHOTO_QUALITY = 85
PHOTO_DAYS = 30
PHOTO_FORMATS = ("JPEG", "PNG", "WEBP")
SWEEP_LIMIT = 100


def prepare_photo(raw: bytes) -> bytes:
    """The photo as WebP: turned the way it was taken, at most 2200 px, and without EXIF such as the location."""
    max_bytes = settings.receipt_max_mb * 1024 * 1024
    if len(raw) > max_bytes:
        raise api_error(413, ErrorCode.RECEIPT_TOO_LARGE, {"max_mb": settings.receipt_max_mb})
    try:
        with Image.open(io.BytesIO(raw), formats=PHOTO_FORMATS) as image:
            image.load()
            upright = ImageOps.exif_transpose(image).convert("RGB")
    except Image.DecompressionBombError:
        raise api_error(413, ErrorCode.RECEIPT_DIMENSIONS_TOO_LARGE) from None
    except (UnidentifiedImageError, OSError, ValueError, SyntaxError):
        raise api_error(400, ErrorCode.SPLIT_BILL_PHOTO_INVALID) from None
    upright.thumbnail((PHOTO_MAX_SIDE, PHOTO_MAX_SIDE))
    # A fresh image carries none of the source's metadata.
    clean = Image.new("RGB", upright.size)
    clean.paste(upright)
    output = io.BytesIO()
    clean.save(output, format="WEBP", quality=PHOTO_QUALITY)
    return output.getvalue()


def photo_file(relative_path: str) -> Path:
    root = Path(settings.receipts_dir).expanduser().resolve()
    path = (root / relative_path).resolve()
    if root not in path.parents:
        raise api_error(500, ErrorCode.RECEIPT_PATH_INVALID)
    return path


def _lock_bill(cur, user_id: str, bill_id: str) -> None:
    cur.execute("SELECT 1 FROM split_bills WHERE user_id = %s AND id = %s FOR UPDATE", (user_id, bill_id))
    if not cur.fetchone():
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)


def photo_rows(cur, user_id: str, bill_id: str) -> list[dict]:
    cur.execute(
        """SELECT p.id, p.path, p.uploaded_at FROM split_bill_photos p JOIN split_bills b ON b.id = p.bill_id
           WHERE b.user_id = %s AND p.bill_id = %s ORDER BY p.uploaded_at, p.id""",
        (user_id, bill_id),
    )
    return cur.fetchall()


def add_photo(user_id: str, bill_id: str, raw: bytes) -> dict:
    content = prepare_photo(raw)
    photo_id = str(uuid4())
    path = f"{user_id}/split-bills/{photo_id}.webp"
    try:
        with db_conn() as conn, conn.cursor() as cur:
            _lock_bill(cur, user_id, bill_id)
            if len(photo_rows(cur, user_id, bill_id)) >= PHOTO_LIMIT:
                raise api_error(422, ErrorCode.SPLIT_BILL_PHOTO_LIMIT, {"limit": PHOTO_LIMIT})
            store_receipt(path, content)
            cur.execute("INSERT INTO split_bill_photos (id, bill_id, path) VALUES (%s, %s, %s)",
                        (photo_id, bill_id, path))
            conn.commit()
    except Exception:
        remove_receipt_file(path)
        raise
    return {"id": photo_id}


def get_photo(user_id: str, bill_id: str, photo_id: str) -> Path:
    with db_conn() as conn, conn.cursor() as cur:
        row = next((row for row in photo_rows(cur, user_id, bill_id) if str(row["id"]) == photo_id), None)
    path = photo_file(row["path"]) if row else None
    if path is None or not path.is_file():
        raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
    return path


def delete_photo(user_id: str, bill_id: str, photo_id: str) -> None:
    with db_conn() as conn, conn.cursor() as cur:
        _lock_bill(cur, user_id, bill_id)
        cur.execute("DELETE FROM split_bill_photos WHERE bill_id = %s AND id = %s RETURNING path", (bill_id, photo_id))
        row = cur.fetchone()
        if not row:
            raise api_error(404, ErrorCode.SPLIT_BILL_NOT_FOUND)
        conn.commit()
    remove_receipt_file(row["path"])


def sweep_photos() -> int:
    """Delete photos older than 30 days, a bounded batch at a time; the bill stays."""
    with db_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """DELETE FROM split_bill_photos WHERE id IN (
                   SELECT id FROM split_bill_photos WHERE uploaded_at < NOW() - make_interval(days => %s)
                   ORDER BY uploaded_at LIMIT %s FOR UPDATE SKIP LOCKED)
               RETURNING path""",
            (PHOTO_DAYS, SWEEP_LIMIT),
        )
        paths = [row["path"] for row in cur.fetchall()]
        conn.commit()
    for path in paths:
        remove_receipt_file(path)
    return len(paths)
