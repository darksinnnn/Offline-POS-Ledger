"""Hypothesis property-based convergence tests for M4 Loyalty PN-Counter."""

from __future__ import annotations

import random
import uuid

from hypothesis import given, settings as hyp_settings, strategies as st

from app.domain.loyalty import (
    compute_loyalty_status,
    compute_pn_balance,
    validate_online_loyalty_burn,
)


@hyp_settings(max_examples=80, deadline=None)
@given(
    opening=st.integers(min_value=0, max_value=10_000),
    ops=st.lists(
        st.tuples(
            st.sampled_from(["S1", "S2", "S3", "S4"]),
            st.sampled_from(["earn", "burn"]),
            st.integers(min_value=1, max_value=1_000),
        ),
        min_size=1,
        max_size=30,
    ),
    duplicate_indices=st.lists(st.integers(min_value=0, max_value=29), max_size=10),
    seed=st.integers(min_value=0, max_value=1_000_000),
)
def test_property_pn_counter_permutation_and_duplicate_convergence(
    opening: int,
    ops: list[tuple[str, str, int]],
    duplicate_indices: list[int],
    seed: int,
) -> None:
    """Any arrival permutation + duplicate deliveries of earn/burn events converge identically."""
    unique_events = [
        (uuid.uuid4(), store_id, kind, pts) for store_id, kind, pts in ops
    ]
    with_dups = list(unique_events)
    for idx in duplicate_indices:
        with_dups.append(unique_events[idx % len(unique_events)])

    def reduce_stream(stream):
        seen: set[uuid.UUID] = set()
        p_map: dict[str, int] = {}
        n_map: dict[str, int] = {}
        for eid, sid, kind, pts in stream:
            if eid in seen:
                continue
            seen.add(eid)
            if kind == "earn":
                p_map[sid] = p_map.get(sid, 0) + pts
            else:
                n_map[sid] = n_map.get(sid, 0) + pts
        bal = compute_pn_balance(opening, p_map, n_map)
        st_name, debt = compute_loyalty_status(bal)
        return p_map, n_map, bal, st_name, debt

    forward = reduce_stream(with_dups)
    reverse = reduce_stream(list(reversed(with_dups)))

    rng = random.Random(seed)
    shuffled = list(with_dups)
    rng.shuffle(shuffled)
    shuffled_res = reduce_stream(shuffled)

    assert forward == reverse == shuffled_res


@hyp_settings(max_examples=50, deadline=None)
@given(
    balance=st.integers(min_value=-5_000, max_value=5_000),
    requested=st.integers(min_value=1, max_value=6_000),
)
def test_property_online_burn_never_produces_negative_balance(
    balance: int,
    requested: int,
) -> None:
    """Online burn guard permits only non-negative balances >= requested_points."""
    ok, reason = validate_online_loyalty_burn(balance, requested)
    if balance < 0:
        assert ok is False and reason == "NEGATIVE_BALANCE_BLOCKED"
    elif requested > balance:
        assert ok is False and reason == "INSUFFICIENT_POINTS"
    else:
        assert ok is True and reason is None and (balance - requested >= 0)
