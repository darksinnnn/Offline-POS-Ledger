"""Unit tests verifying Oracle independence (zero app.* imports) & generator exact ratios."""

from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path

from harness.generators.workload import generate_workload
from harness.oracle.ledger_oracle import IndependentLedgerOracle


def test_oracle_has_zero_app_imports() -> None:
    oracle_file = Path(__file__).resolve().parents[2] / "harness" / "oracle" / "ledger_oracle.py"
    tree = ast.parse(oracle_file.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("app"), f"Forbidden import {alias.name} in oracle"
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            assert not mod.startswith("app"), f"Forbidden import {mod} in oracle"


def test_generator_exact_counts_and_oracle_self_consistency() -> None:
    now = datetime(2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc)
    wl = generate_workload(
        total_events=10_000,
        seed=42,
        anchor_utc=now,
        lease_issued_floor_utc=now - timedelta(seconds=10),
    )
    assert wl.total_submitted_events == 10_000
    assert wl.duplicate_events_count == 1_200  # exact 12%
    assert wl.orphan_return_count == 300  # exact 3%
    assert wl.unique_events_count == 8_800
    assert len(wl.outages) == 20
    assert sum(wl.distribution_by_type.values()) == 10_000

    # Feed full generated sequence into IndependentLedgerOracle cleanly
    stores_meta = {s.store_id: (s.timezone, s.cutoff_minute) for s in wl.stores}
    oracle = IndependentLedgerOracle(stores_meta=stores_meta)
    for g in wl.giftcard_setups:
        oracle.apply_giftcard_load(
            card_id=g.card_id,
            amount_minor=g.initial_balance_minor,
            max_exposure_minor=g.max_exposure_minor,
            max_store_allowance_minor=g.max_store_allowance_minor,
        )
        oracle.apply_giftcard_lease(
            lease_id=g.lease_id,
            card_id=g.card_id,
            store_id=g.store_id,
            terminal_id=g.terminal_id,
            allowance_minor=g.allowance_minor,
            issued_at=now - timedelta(seconds=20),
            expires_at=now + timedelta(hours=8),
        )
    for lspec in wl.loyalty_setups:
        oracle.apply_loyalty_opening_balance(
            account_id=lspec.account_id, points=lspec.opening_balance_points
        )

    for q in wl.wave1_worker_queues:
        for b in q:
            for ev in b:
                oracle.apply_batch_event(ev, decision_at=now)
    for sid, cdate in wl.day_close_targets:
        oracle.apply_day_close(sid, cdate)
    for q in wl.wave2_worker_queues:
        for b in q:
            for ev in b:
                oracle.apply_batch_event(ev, decision_at=now)
    for out in wl.outages:
        for b in out.shuffled_batches:
            for ev in b:
                oracle.apply_batch_event(ev, decision_at=now)
    for b in wl.replay_duplicate_batches:
        for ev in b:
            oracle.apply_batch_event(ev, decision_at=now)

    assert oracle.submitted_attempts == 10_000
    assert oracle.duplicate_count == 1_200
    assert len(oracle.compute_totals_sha256()) == 64
