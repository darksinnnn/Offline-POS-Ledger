"""Loyalty PN-Counter multi-store permutation convergence stress via Nginx."""

from __future__ import annotations

import random
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from harness.oracle.ledger_oracle import IndependentLedgerOracle


@dataclass(frozen=True, slots=True)
class LoyaltyConvergenceResult:
    modes_tested: list[str]
    accounts_converged: int
    mismatches_against_oracle: int
    expected_final_balance_points: int
    expected_earned_points: int
    expected_burned_points: int
    expected_status: str


def run_loyalty_convergence_scenario(
    *,
    base_url: str,
    admin_db_url: str,
    oracle: IndependentLedgerOracle,
    seed: int,
) -> LoyaltyConvergenceResult:
    """Test ordered, reverse, random shuffled, duplicate, and 2-replica concurrent loyalty uploads."""
    tag = f"HLOY-{seed}-{uuid.uuid4().hex[:5]}"
    stores = [f"{tag}-S0", f"{tag}-S1", f"{tag}-S2"]
    eng = create_engine(admin_db_url, pool_pre_ping=True, future=True)
    with Session(eng) as s:
        for sid in stores:
            s.execute(
                text(
                    "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                    "VALUES (:sid, 'UTC', 120, true) ON CONFLICT (store_id) DO NOTHING"
                ),
                {"sid": sid},
            )
            oracle.stores_meta[sid] = ("UTC", 120)
        s.commit()
    eng.dispose()

    now = datetime.now(timezone.utc)
    # Mix of earns & burns yielding a net non-negative balance after intermediate negative excursion:
    # opening 500 + (120+230+150=500 earned) - (400+300+100=800 burned) = 200
    template_ops = [
        ("loyalty_burn", 0, 400, 1),
        ("loyalty_burn", 1, 300, 2),
        ("loyalty_earn", 0, 120, 3),
        ("loyalty_earn", 2, 230, 4),
        ("loyalty_burn", 2, 100, 5),
        ("loyalty_earn", 1, 150, 6),
    ]

    modes = ["ordered", "reverse", "random_perm_1", "random_perm_2", "concurrent_replicas"]
    accounts = {m: f"{tag}-{m}" for m in modes}
    rng = random.Random(seed)

    with httpx.Client(base_url=base_url, timeout=15.0) as client:
        for mode, acc_id in accounts.items():
            r_open = client.post(
                f"/api/v1/loyalty/{acc_id}/opening-balance",
                headers={"Idempotency-Key": f"open-{acc_id}"},
                json={"points": 500},
            )
            if r_open.status_code != 201:
                raise RuntimeError(f"Opening balance failed: {r_open.status_code} {r_open.text}")
            oracle.apply_loyalty_opening_balance(account_id=acc_id, points=500)

            evs = [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": etype,
                    "store_id": stores[s_idx],
                    "terminal_id": "T1",
                    "occurred_at": (now - timedelta(minutes=off)).isoformat(),
                    "payload": (
                        {"account_id": acc_id, "points": pts}
                        if etype == "loyalty_earn"
                        else {"account_id": acc_id, "points": pts, "mode": "offline"}
                    ),
                }
                for etype, s_idx, pts, off in template_ops
            ]

            if mode == "reverse":
                evs = list(reversed(evs))
            elif mode.startswith("random_perm"):
                rng.shuffle(evs)
                # Include duplicate deliveries
                evs.extend([evs[0], evs[-1]])

            if mode == "concurrent_replicas":
                bar = threading.Barrier(2, timeout=5)
                part_a = evs[:3] + [evs[0]]
                part_b = evs[3:] + [evs[3]]

                def send(batch_evs: list[dict]) -> None:
                    bar.wait()
                    r = client.post("/api/v1/events/batch", json={"events": batch_evs})
                    if r.status_code != 200:
                        raise RuntimeError(f"Concurrent loyalty upload failed: {r.status_code} {r.text}")

                with ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(send, part_a)
                    f2 = pool.submit(send, part_b)
                    f1.result(timeout=15)
                    f2.result(timeout=15)
            else:
                r = client.post("/api/v1/events/batch", json={"events": evs})
                if r.status_code != 200:
                    raise RuntimeError(f"Loyalty upload failed: {r.status_code} {r.text}")

            for ev in evs:
                oracle.apply_batch_event(ev, decision_at=now)

        # Verify every account's P[store], N[store], and balance match the IndependentOracle verbatim
        mismatches = 0
        for acc_id in accounts.values():
            actual = client.get(f"/api/v1/loyalty/{acc_id}").json()
            expected = oracle.loyalty[acc_id]
            expected_comps = [
                {
                    "store_id": sid,
                    "earned_points": expected.earned_by_store.get(sid, 0),
                    "burned_points": expected.burned_by_store.get(sid, 0),
                }
                for sid in sorted(set(expected.earned_by_store) | set(expected.burned_by_store))
            ]
            if (
                actual["opening_balance_points"] != expected.opening_balance_points
                or actual["total_earned_points"] != expected.total_earned_points
                or actual["total_burned_points"] != expected.total_burned_points
                or actual["current_balance_points"] != expected.current_balance_points
                or actual["status"] != expected.status
                or actual["debt_points"] != expected.debt_points
                or actual["store_components"] != expected_comps
            ):
                mismatches += 1

    ref = oracle.loyalty[accounts["ordered"]]
    return LoyaltyConvergenceResult(
        modes_tested=modes,
        accounts_converged=len(modes) - mismatches,
        mismatches_against_oracle=mismatches,
        expected_final_balance_points=ref.current_balance_points,
        expected_earned_points=ref.total_earned_points,
        expected_burned_points=ref.total_burned_points,
        expected_status=ref.status,
    )
