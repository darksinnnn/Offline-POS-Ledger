"""Hypothesis property tests for canonical SHA-256 serialization & deterministic replay order."""

from __future__ import annotations

import hashlib
import json
import random
import uuid
from datetime import date, datetime, timedelta, timezone

from hypothesis import given, settings as hyp_settings, strategies as st

from app.db.models import EventLog
from app.domain.canonical_totals import (
    CanonicalStoreDayRow,
    compute_totals_sha256_from_rows,
    serialize_totals_canonical_bytes,
)
from app.services.replay import order_events_deterministically


@hyp_settings(max_examples=80, deadline=None)
@given(
    items=st.lists(
        st.tuples(
            st.sampled_from(["STORE-A", "STORE-B", "STORE-10", "STORE-2"]),
            st.integers(min_value=0, max_value=15),
            st.integers(min_value=0, max_value=100_000),
            st.integers(min_value=0, max_value=50_000),
            st.integers(min_value=0, max_value=20_000),
            st.integers(min_value=-20_000, max_value=20_000),
            st.booleans(),
        ),
        unique_by=lambda t: (t[0], t[1]),
        max_size=25,
    ),
    seed=st.integers(min_value=0, max_value=1_000_000),
)
def test_property_canonical_totals_jsonl_order_invariant_and_strict_schema(
    items: list[tuple[str, int, int, int, int, int, bool]],
    seed: int,
) -> None:
    """Shuffling StoreDayTotal rows preserves exact canonical bytes & SHA-256."""
    base_date = date(2026, 12, 1)
    rows = [
        CanonicalStoreDayRow(
            store_id=sid,
            business_date=base_date + timedelta(days=day_off),
            gross_sales_minor=gross,
            returns_minor=ret,
            voids_minor=void,
            adjustments_minor=adj,
            net_total_minor=gross - ret - void + adj,
            is_closed=is_closed,
        )
        for sid, day_off, gross, ret, void, adj, is_closed in items
    ]

    raw_bytes = serialize_totals_canonical_bytes(rows)
    digest = compute_totals_sha256_from_rows(rows)
    assert digest == hashlib.sha256(raw_bytes).hexdigest()

    shuffled = list(rows)
    random.Random(seed).shuffle(shuffled)
    assert serialize_totals_canonical_bytes(shuffled) == raw_bytes
    assert compute_totals_sha256_from_rows(shuffled) == digest

    if not rows:
        assert raw_bytes == b""
    else:
        lines = raw_bytes.decode("utf-8").splitlines()
        assert raw_bytes.endswith(b"\n")
        assert len(lines) == len(rows)
        for line in lines:
            parsed = json.loads(line)
            assert list(parsed.keys()) == [
                "adjustments_minor",
                "business_date",
                "gross_sales_minor",
                "is_closed",
                "net_total_minor",
                "returns_minor",
                "store_id",
                "voids_minor",
            ]
            assert type(parsed["is_closed"]) is bool
            assert type(parsed["net_total_minor"]) is int


@hyp_settings(max_examples=50, deadline=None)
@given(
    counts=st.tuples(
        st.integers(min_value=0, max_value=10),
        st.integers(min_value=0, max_value=10),
        st.integers(min_value=0, max_value=10),
    ),
    seed=st.integers(min_value=0, max_value=1_000_000),
)
def test_property_deterministic_replay_ordering_preserves_store_seq(
    counts: tuple[int, int, int],
    seed: int,
) -> None:
    """Any input row fetch order converges to an identical per-store store_seq replay order."""
    ts = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    n_s1, n_s2, n_cent = counts
    rows: list[EventLog] = []
    lseq = 1

    for sseq in range(1, n_s1 + 1):
        rows.append(
            EventLog(
                ledger_seq=lseq,
                event_id=uuid.uuid4(),
                payload_hash="a" * 64,
                event_type="sale",
                store_id="S1",
                store_seq=sseq,
                occurred_at=ts,
                received_at=ts,
                decision_at=ts,
                payload={},
            )
        )
        lseq += 1

    for sseq in range(1, n_s2 + 1):
        rows.append(
            EventLog(
                ledger_seq=lseq,
                event_id=uuid.uuid4(),
                payload_hash="b" * 64,
                event_type="sale",
                store_id="S2",
                store_seq=sseq,
                occurred_at=ts,
                received_at=ts,
                decision_at=ts,
                payload={},
            )
        )
        lseq += 1

    for _ in range(n_cent):
        rows.append(
            EventLog(
                ledger_seq=lseq,
                event_id=uuid.uuid4(),
                payload_hash="c" * 64,
                event_type="giftcard_load",
                store_id=None,
                store_seq=None,
                occurred_at=ts,
                received_at=ts,
                decision_at=ts,
                payload={},
            )
        )
        lseq += 1

    expected_order = [r.ledger_seq for r in order_events_deterministically(rows)]
    shuffled = list(rows)
    random.Random(seed).shuffle(shuffled)
    reordered = order_events_deterministically(shuffled)
    assert [r.ledger_seq for r in reordered] == expected_order

    for sid in ("S1", "S2"):
        seqs = [r.store_seq for r in reordered if r.store_id == sid]
        assert seqs == sorted(seqs)
