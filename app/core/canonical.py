"""Deterministic canonical serialization and SHA-256 payload fingerprinting."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any, Sequence
from uuid import UUID

from pydantic import BaseModel

from app.schemas.events import BatchEventIn


def format_utc_iso(dt: datetime) -> str:
    """Normalize a timezone-aware datetime to a canonical UTC ISO-8601 string."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Cannot canonicalize naive datetime")
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def canonicalize_value(value: Any) -> Any:
    """Recursively convert Python/Pydantic types into deterministic JSON-safe primitives."""
    if isinstance(value, BaseModel):
        return canonicalize_value(value.model_dump(mode="python"))
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return format_utc_iso(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {str(k): canonicalize_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [canonicalize_value(v) for v in value]
    if isinstance(value, float):
        raise ValueError("Floating-point values are forbidden in canonical financial payloads")
    return value


def canonical_json_bytes(obj: Any) -> bytes:
    """Serialize a canonicalized object as compact UTF-8 JSON with sorted keys."""
    normalized = canonicalize_value(obj)
    serialized = json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )
    return serialized.encode("utf-8")


def canonicalize_event_identity(
    *,
    event_id: UUID,
    event_type: str,
    store_id: str | None,
    terminal_id: str | None,
    occurred_at: datetime,
    payload: Any,
) -> dict[str, Any]:
    """Build the canonical identity envelope covering all event-identity fields (PRD §3.1)."""
    return {
        "event_id": str(event_id),
        "event_type": event_type,
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": format_utc_iso(occurred_at),
        "payload": canonicalize_value(payload),
    }


def compute_payload_hash(event: BatchEventIn) -> str:
    """Compute SHA-256 hex digest over the canonical event identity envelope."""
    envelope = canonicalize_event_identity(
        event_id=event.event_id,
        event_type=event.event_type.value,
        store_id=event.store_id,
        terminal_id=event.terminal_id,
        occurred_at=event.occurred_at,
        payload=event.typed_payload,
    )
    return hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()


def compute_batch_fingerprint(items: Sequence[tuple[UUID, str]]) -> str:
    """Compute deterministic SHA-256 fingerprint for a batch's ordered event identities."""
    canonical_items = [[str(event_id), payload_hash] for event_id, payload_hash in items]
    return hashlib.sha256(canonical_json_bytes(canonical_items)).hexdigest()


def compute_request_hash(payload: Any) -> str:
    """Compute SHA-256 hex digest for API idempotency request bodies."""
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()
