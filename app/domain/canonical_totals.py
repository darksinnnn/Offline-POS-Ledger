"""Deterministic canonical JSONL serializer and SHA-256 hash for store_day_totals (PRD §3.9)."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import date
from typing import Iterable

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.db.models import StoreDayTotal


@dataclass(frozen=True, slots=True)
class CanonicalStoreDayRow:
    """Exact column tuple required for canonical store_day_totals hashing."""

    store_id: str
    business_date: date
    gross_sales_minor: int
    returns_minor: int
    voids_minor: int
    adjustments_minor: int
    net_total_minor: int
    is_closed: bool

    def to_canonical_dict(self) -> dict[str, str | int | bool]:
        """Return exact column mapping; ints remain strict ints and booleans strict bools."""
        return {
            "adjustments_minor": int(self.adjustments_minor),
            "business_date": self.business_date.isoformat(),
            "gross_sales_minor": int(self.gross_sales_minor),
            "is_closed": bool(self.is_closed),
            "net_total_minor": int(self.net_total_minor),
            "returns_minor": int(self.returns_minor),
            "store_id": str(self.store_id),
            "voids_minor": int(self.voids_minor),
        }


def serialize_totals_canonical_bytes(rows: Iterable[CanonicalStoreDayRow]) -> bytes:
    """Sort rows deterministically (store_id UTF-8 C-order ASC, business_date ASC) and emit UTF-8 JSONL."""
    ordered = sorted(
        rows,
        key=lambda r: (r.store_id.encode("utf-8"), r.business_date),
    )
    if not ordered:
        return b""

    lines: list[str] = []
    for row in ordered:
        # Lexicographically sorted keys, compact separators, UTF-8, single trailing '\n'.
        serialized = json.dumps(
            row.to_canonical_dict(),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        )
        lines.append(serialized)
    return ("\n".join(lines) + "\n").encode("utf-8")


def compute_totals_sha256_from_rows(rows: Iterable[CanonicalStoreDayRow]) -> str:
    """Compute hex SHA-256 digest over canonical UTF-8 JSONL bytes (empty -> sha256(b''))."""
    payload = serialize_totals_canonical_bytes(rows)
    return hashlib.sha256(payload).hexdigest()


def compute_generation_totals_sha256(session: Session, *, generation_id: int) -> str:
    """Fetch store_day_totals for generation_id in PostgreSQL C collation order and hash them."""
    db_rows = (
        session.execute(
            select(StoreDayTotal)
            .where(StoreDayTotal.generation_id == generation_id)
            .order_by(text('store_id COLLATE "C" ASC'), StoreDayTotal.business_date.asc())
        )
        .scalars()
        .all()
    )
    canonical_rows = [
        CanonicalStoreDayRow(
            store_id=row.store_id,
            business_date=row.business_date,
            gross_sales_minor=row.gross_sales_minor,
            returns_minor=row.returns_minor,
            voids_minor=row.voids_minor,
            adjustments_minor=row.adjustments_minor,
            net_total_minor=row.net_total_minor,
            is_closed=row.is_closed,
        )
        for row in db_rows
    ]
    return compute_totals_sha256_from_rows(canonical_rows)
