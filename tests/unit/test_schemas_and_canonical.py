"""Unit tests for M1.2 strict event schemas and canonical payload hashing."""

from __future__ import annotations

import uuid

import pytest
from pydantic import ValidationError

from app.core.canonical import compute_batch_fingerprint, compute_payload_hash
from app.schemas.events import BatchEventIn, BatchIngestRequest


def test_canonical_hash_is_key_order_and_timezone_offset_invariant() -> None:
    eid = uuid.uuid4()
    ev_a = BatchEventIn.model_validate(
        {
            "event_id": str(eid),
            "event_type": "return",
            "store_id": "STORE-UTC",
            "terminal_id": "T-1",
            "occurred_at": "2026-12-08T10:00:00Z",
            "payload": {
                "amount_minor": 500,
                "original_sale_id": "S-1",
                "return_id": "R-1",
            },
        }
    )
    ev_b = BatchEventIn.model_validate(
        {
            "event_id": str(eid).upper(),
            "event_type": "return",
            "store_id": "STORE-UTC",
            "terminal_id": "T-1",
            "occurred_at": "2026-12-08T15:30:00+05:30",
            "payload": {
                "return_id": "R-1",
                "original_sale_id": "S-1",
                "amount_minor": 500,
            },
        }
    )
    assert compute_payload_hash(ev_a) == compute_payload_hash(ev_b)


def test_canonical_hash_changes_on_any_envelope_or_payload_mutation() -> None:
    eid = uuid.uuid4()
    base = {
        "event_id": str(eid),
        "event_type": "sale",
        "store_id": "STORE-UTC",
        "terminal_id": "T-1",
        "occurred_at": "2026-12-08T10:00:00Z",
        "payload": {"sale_id": "S-1", "amount_minor": 1000},
    }
    h_base = compute_payload_hash(BatchEventIn.model_validate(base))

    mutated_amount = {**base, "payload": {"sale_id": "S-1", "amount_minor": 1001}}
    mutated_store = {**base, "store_id": "STORE-NYC"}
    mutated_time = {**base, "occurred_at": "2026-12-08T10:00:01Z"}

    assert compute_payload_hash(BatchEventIn.model_validate(mutated_amount)) != h_base
    assert compute_payload_hash(BatchEventIn.model_validate(mutated_store)) != h_base
    assert compute_payload_hash(BatchEventIn.model_validate(mutated_time)) != h_base


@pytest.mark.parametrize("bad_amount", [0, -100, 10.5, 10.0, "100", True, False])
def test_money_fields_reject_non_positive_floats_strings_and_booleans(bad_amount) -> None:
    with pytest.raises(ValidationError):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "sale",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00Z",
                "payload": {"sale_id": "S-1", "amount_minor": bad_amount},
            }
        )


def test_online_giftcard_and_loyalty_burns_rejected_in_batch_schema() -> None:
    with pytest.raises(ValidationError, match="Online giftcard_redeem"):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "giftcard_redeem",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00Z",
                "payload": {"card_id": "C-1", "amount_minor": 100, "mode": "online"},
            }
        )

    with pytest.raises(ValidationError, match="Online loyalty_burn"):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "loyalty_burn",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00Z",
                "payload": {"account_id": "A-1", "points": 50, "mode": "online"},
            }
        )


def test_offline_giftcard_redeem_requires_lease_id_and_naive_timestamps_rejected() -> None:
    with pytest.raises(ValidationError, match="lease_id"):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "giftcard_redeem",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00Z",
                "payload": {"card_id": "C-1", "amount_minor": 100, "mode": "offline", "terminal_seq": 1},
            }
        )

    with pytest.raises(ValidationError, match="terminal_seq"):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "giftcard_redeem",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00Z",
                "payload": {"card_id": "C-1", "amount_minor": 100, "mode": "offline", "lease_id": "L-1"},
            }
        )

    with pytest.raises(ValidationError, match="UTC or timezone offset"):
        BatchEventIn.model_validate(
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "sale",
                "store_id": "STORE-UTC",
                "terminal_id": "T-1",
                "occurred_at": "2026-12-08T10:00:00",
                "payload": {"sale_id": "S-1", "amount_minor": 100},
            }
        )


def test_batch_request_size_bounds_and_fingerprint() -> None:
    with pytest.raises(ValidationError):
        BatchIngestRequest.model_validate({"events": []})

    e1 = uuid.uuid4()
    fp1 = compute_batch_fingerprint([(e1, "a" * 64)])
    fp2 = compute_batch_fingerprint([(e1, "a" * 64)])
    assert len(fp1) == 64
    assert fp1 == fp2
