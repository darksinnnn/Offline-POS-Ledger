"""Unit tests for M5 canonical store_day_totals JSONL SHA-256 and deterministic replay ordering."""

from __future__ import annotations

import hashlib
import uuid
from datetime import date, datetime, timezone

from app.db.models import EventLog
from app.domain.canonical_totals import (
    CanonicalStoreDayRow,
    compute_totals_sha256_from_rows,
    serialize_totals_canonical_bytes,
)
from app.services.replay import order_events_deterministically


def test_canonical_totals_empty_and_known_fixture() -> None:
    assert serialize_totals_canonical_bytes([]) == b""
    assert compute_totals_sha256_from_rows([]) == hashlib.sha256(b"").hexdigest()

    row_b = CanonicalStoreDayRow(
        store_id="STORE-2",
        business_date=date(2026, 12, 8),
        gross_sales_minor=5000,
        returns_minor=500,
        voids_minor=0,
        adjustments_minor=-200,
        net_total_minor=4300,
        is_closed=True,
    )
    row_a = CanonicalStoreDayRow(
        store_id="STORE-10",
        business_date=date(2026, 12, 9),
        gross_sales_minor=1000,
        returns_minor=0,
        voids_minor=0,
        adjustments_minor=0,
        net_total_minor=1000,
        is_closed=False,
    )
    row_a_earlier = CanonicalStoreDayRow(
        store_id="STORE-10",
        business_date=date(2026, 12, 8),
        gross_sales_minor=2000,
        returns_minor=0,
        voids_minor=2000,
        adjustments_minor=0,
        net_total_minor=0,
        is_closed=True,
    )

    # C collation order: "STORE-10" < "STORE-2", then business_date ASC
    expected_bytes = (
        b'{"adjustments_minor":0,"business_date":"2026-12-08","gross_sales_minor":2000,'
        b'"is_closed":true,"net_total_minor":0,"returns_minor":0,"store_id":"STORE-10","voids_minor":2000}\n'
        b'{"adjustments_minor":0,"business_date":"2026-12-09","gross_sales_minor":1000,'
        b'"is_closed":false,"net_total_minor":1000,"returns_minor":0,"store_id":"STORE-10","voids_minor":0}\n'
        b'{"adjustments_minor":-200,"business_date":"2026-12-08","gross_sales_minor":5000,'
        b'"is_closed":true,"net_total_minor":4300,"returns_minor":500,"store_id":"STORE-2","voids_minor":0}\n'
    )
    actual_bytes = serialize_totals_canonical_bytes([row_b, row_a, row_a_earlier])
    assert actual_bytes == expected_bytes
    assert compute_totals_sha256_from_rows([row_b, row_a, row_a_earlier]) == hashlib.sha256(
        expected_bytes
    ).hexdigest()


def test_deterministic_replay_ordering_honors_store_seq_and_ledger_seq() -> None:
    ts = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)

    def mk(lseq: int, sid: str | None, sseq: int | None) -> EventLog:
        return EventLog(
            ledger_seq=lseq,
            event_id=uuid.uuid4(),
            payload_hash="0" * 64,
            event_type="sale" if sid else "giftcard_load",
            store_id=sid,
            store_seq=sseq,
            occurred_at=ts,
            received_at=ts,
            decision_at=ts,
            payload={},
        )

    # Even if store S1 rows appear inverted in ledger_seq (seq 2 had ledger_seq 10, seq 1 had 12),
    # per-store store_seq=1 must replay before store_seq=2.
    c1 = mk(5, None, None)
    s1_2 = mk(10, "S1", 2)
    s2_1 = mk(11, "S2", 1)
    s1_1 = mk(12, "S1", 1)

    ordered = order_events_deterministically([s1_2, c1, s1_1, s2_1])
    s1_seqs = [r.store_seq for r in ordered if r.store_id == "S1"]
    assert s1_seqs == [1, 2]
    assert ordered[0] is c1
