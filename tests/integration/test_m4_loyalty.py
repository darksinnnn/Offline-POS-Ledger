"""PostgreSQL integration and two-replica concurrency tests for M4 Loyalty Ledger."""

from __future__ import annotations

import os
import random
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.models import (
    EventLog,
    LoyaltyAccount,
    LoyaltyAudit,
    LoyaltyComponent,
    ProjectionGeneration,
    Store,
)
from app.main import create_app
from app.projections.loyalty_writer import (
    apply_loyalty_event,
    apply_loyalty_opening_balance_event,
)
from app.schemas.common import EventType
from harness.clock_control import initialize_simulation_clock


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


def _create_m4_stores(db_session: Session, count: int = 4) -> list[str]:
    suffix = uuid.uuid4().hex[:6]
    sids = [f"M4-S{i}-{suffix}" for i in range(1, count + 1)]
    rows = [
        {"store_id": sid, "timezone": "UTC", "cutoff_minute": 120, "enabled": True}
        for sid in sids
    ]
    db_session.execute(
        pg_insert(Store).values(rows).on_conflict_do_nothing(index_elements=["store_id"])
    )
    db_session.commit()
    return sids


@pytest.fixture()
def sim_clock_guard(db_session: Session):
    yield
    db_session.rollback()
    db_session.execute(
        text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
    )
    db_session.commit()


def _earn_ev(
    *,
    store_id: str,
    terminal_id: str,
    account_id: str,
    points: int,
    occurred_at: datetime,
    event_id: uuid.UUID | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid.uuid4()),
        "event_type": "loyalty_earn",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": occurred_at.isoformat(),
        "payload": {"account_id": account_id, "points": points},
    }


def _offline_burn_ev(
    *,
    store_id: str,
    terminal_id: str,
    account_id: str,
    points: int,
    occurred_at: datetime,
    event_id: uuid.UUID | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid.uuid4()),
        "event_type": "loyalty_burn",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": occurred_at.isoformat(),
        "payload": {"account_id": account_id, "points": points, "mode": "offline"},
    }


def test_opening_balance_idempotency_and_negative_balance_lifecycle(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m4_stores(db_session, 4)
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-loy1")
    )
    app2 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api2-loy1")
    )
    acc_id = f"ACC-M4-{uuid.uuid4().hex[:8]}"

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # Unknown account -> 404
            assert c1.get(f"/api/v1/loyalty/{acc_id}").status_code == 404
            assert (
                c1.post(
                    f"/api/v1/loyalty/{acc_id}/burn-online",
                    headers={"Idempotency-Key": "miss-burn"},
                    json={"points": 50},
                ).status_code
                == 404
            )

            # Negative opening balance -> 422
            assert (
                c1.post(
                    f"/api/v1/loyalty/{acc_id}/opening-balance",
                    headers={"Idempotency-Key": "bad-neg"},
                    json={"points": -1},
                ).status_code
                == 422
            )

            # 1. Opening balance initialized once (500) -> 201
            r_open = c1.post(
                f"/api/v1/loyalty/{acc_id}/opening-balance",
                headers={"Idempotency-Key": "open-1"},
                json={"points": 500},
            )
            assert r_open.status_code == 201
            assert r_open.json()["opening_balance_points"] == 500
            assert r_open.json()["current_balance_points"] == 500
            assert r_open.json()["status"] == "ACTIVE"

            # Same Idempotency-Key + same payload -> exact replay 201
            r_open_dup = c2.post(
                f"/api/v1/loyalty/{acc_id}/opening-balance",
                headers={"Idempotency-Key": "open-1"},
                json={"points": 500},
            )
            assert r_open_dup.status_code == 201
            assert r_open_dup.json() == r_open.json()

            # Same Idempotency-Key + different payload -> 409 IDEMPOTENCY_KEY_REUSE
            r_open_reuse = c1.post(
                f"/api/v1/loyalty/{acc_id}/opening-balance",
                headers={"Idempotency-Key": "open-1"},
                json={"points": 600},
            )
            assert r_open_reuse.status_code == 409
            assert r_open_reuse.json()["error"] == "IDEMPOTENCY_KEY_REUSE"

            # Different Idempotency-Key -> 409 OPENING_BALANCE_ALREADY_SET (cannot set twice!)
            r_open_second = c2.post(
                f"/api/v1/loyalty/{acc_id}/opening-balance",
                headers={"Idempotency-Key": "open-2"},
                json={"points": 500},
            )
            assert r_open_second.status_code == 409
            assert r_open_second.json()["error"] == "OPENING_BALANCE_ALREADY_SET"

            # 2. Multi-store concurrent offline burns causing negative balance (-200) + duplicates
            e_b1 = _offline_burn_ev(store_id=stores[0], terminal_id="T1", account_id=acc_id, points=300, occurred_at=t0 - timedelta(minutes=5))
            e_b2 = _offline_burn_ev(store_id=stores[1], terminal_id="T1", account_id=acc_id, points=300, occurred_at=t0 - timedelta(minutes=4))
            e_b3 = _offline_burn_ev(store_id=stores[2], terminal_id="T1", account_id=acc_id, points=100, occurred_at=t0 - timedelta(minutes=3))

            b_barrier = threading.Barrier(2, timeout=5)

            def push(client: TestClient, evs: list[dict]) -> dict:
                b_barrier.wait()
                r = client.post("/api/v1/events/batch", json={"events": evs})
                assert r.status_code == 200
                return r.json()

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(push, c1, [e_b1, e_b2, e_b1])  # duplicate e_b1 in batch
                f2 = pool.submit(push, c2, [e_b3, e_b2])  # overlapping duplicate e_b2 across replicas
                res1, res2 = f1.result(timeout=10), f2.result(timeout=10)

            assert res1["accepted"] + res2["accepted"] == 3
            assert res1["flagged"] + res2["flagged"] >= 1

            # Explicit duplicate replay of burns & earns has zero extra effect
            q_neg = c1.get(f"/api/v1/loyalty/{acc_id}").json()
            assert q_neg["opening_balance_points"] == 500
            assert q_neg["total_earned_points"] == 0
            assert q_neg["total_burned_points"] == 700
            assert q_neg["current_balance_points"] == -200
            assert q_neg["status"] == "NEGATIVE_BALANCE"
            assert q_neg["is_negative_balance"] is True
            assert q_neg["debt_points"] == 200

            # 3. Negative balance blocks online burn (even 1 point)
            blocked = c2.post(
                f"/api/v1/loyalty/{acc_id}/burn-online",
                headers={"Idempotency-Key": "online-blocked"},
                json={"points": 1, "store_id": stores[0], "terminal_id": "T1"},
            )
            assert blocked.status_code == 409
            assert blocked.json()["error"] == "NEGATIVE_BALANCE_BLOCKED"

            # 4. Subsequent loyalty_earn restores non-negative balance & clears flag (retains historical audit)
            earn_eid = uuid.uuid4()
            e_earn = _earn_ev(
                store_id=stores[3],
                terminal_id="T1",
                account_id=acc_id,
                points=350,
                occurred_at=t0 - timedelta(minutes=1),
                event_id=earn_eid,
            )
            r_earn = c1.post("/api/v1/events/batch", json={"events": [e_earn, e_earn]})
            assert r_earn.status_code == 200
            assert r_earn.json()["accepted"] == 1
            assert r_earn.json()["duplicates"] == 1
            assert r_earn.json()["flagged"] == 0

            # Duplicate replay via separate request also counts duplicate cleanly
            r_earn_dup = c2.post("/api/v1/events/batch", json={"events": [e_earn]}).json()
            assert r_earn_dup["duplicates"] == 1 and r_earn_dup["accepted"] == 0

            # Conflicting event_id -> 409 and no PN-counter mutation
            bad_conflict = c1.post(
                "/api/v1/events/batch",
                json={
                    "events": [
                        _earn_ev(
                            store_id=stores[3],
                            terminal_id="T1",
                            account_id=acc_id,
                            points=999,
                            occurred_at=t0 - timedelta(minutes=1),
                            event_id=earn_eid,
                        )
                    ]
                },
            )
            assert bad_conflict.status_code == 409

            q_restored = c2.get(f"/api/v1/loyalty/{acc_id}").json()
            assert q_restored["current_balance_points"] == 150
            assert q_restored["status"] == "ACTIVE"
            assert q_restored["is_negative_balance"] is False
            assert q_restored["debt_points"] == 0

            # 5. Online burn now allowed (100 points at stores[0]; > remaining 50 fails INSUFFICIENT_POINTS)
            on_ok = c1.post(
                f"/api/v1/loyalty/{acc_id}/burn-online",
                headers={"Idempotency-Key": "online-ok-1"},
                json={"points": 100, "store_id": stores[0], "terminal_id": "T2"},
            )
            assert on_ok.status_code == 200
            assert on_ok.json()["current_balance_points"] == 50

            # Online burn replay idempotent; exceeding remaining balance rejected
            on_dup = c2.post(
                f"/api/v1/loyalty/{acc_id}/burn-online",
                headers={"Idempotency-Key": "online-ok-1"},
                json={"points": 100, "store_id": stores[0], "terminal_id": "T2"},
            )
            assert on_dup.status_code == 200
            assert on_dup.json() == on_ok.json()

            on_over = c2.post(
                f"/api/v1/loyalty/{acc_id}/burn-online",
                headers={"Idempotency-Key": "online-over"},
                json={"points": 51},
            )
            assert on_over.status_code == 409
            assert on_over.json()["error"] == "INSUFFICIENT_POINTS"

            # Verify audit history contains OPENING_BALANCE_SET, OFFLINE_BURN, NEGATIVE_BALANCE_FLAGGED,
            # EARN, NEGATIVE_BALANCE_CLEARED, ONLINE_BURN and exact per-store P/N vector
            q_final = c1.get(f"/api/v1/loyalty/{acc_id}").json()
            assert q_final["current_balance_points"] == 50
            comp_map = {c["store_id"]: (c["earned_points"], c["burned_points"]) for c in q_final["store_components"]}
            assert comp_map == {
                stores[0]: (0, 400),
                stores[1]: (0, 300),
                stores[2]: (0, 100),
                stores[3]: (350, 0),
            }
            audit_types = [a["audit_type"] for a in q_final["audit_history"]]
            for expected_type in (
                "OPENING_BALANCE_SET",
                "OFFLINE_BURN",
                "NEGATIVE_BALANCE_FLAGGED",
                "EARN",
                "NEGATIVE_BALANCE_CLEARED",
                "ONLINE_BURN",
            ):
                assert expected_type in audit_types
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_two_replica_concurrent_online_burns_and_arrival_permutation_convergence_with_rebuild_parity(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m4_stores(db_session, 3)
    t0 = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-loy2")
    )
    app2 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api2-loy2")
    )

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # 1. Concurrent online burns: balance 500, 5 concurrent 200-pt requests across 2 replicas -> max 2 succeed
            acc_race = f"ACC-RACE-{uuid.uuid4().hex[:8]}"
            assert (
                c1.post(
                    f"/api/v1/loyalty/{acc_race}/opening-balance",
                    headers={"Idempotency-Key": "open-race"},
                    json={"points": 500},
                ).status_code
                == 201
            )

            barrier = threading.Barrier(5, timeout=5)

            def burn_200(client: TestClient, idx: int) -> int:
                barrier.wait()
                return client.post(
                    f"/api/v1/loyalty/{acc_race}/burn-online",
                    headers={"Idempotency-Key": f"burn-race-{idx}"},
                    json={"points": 200},
                ).status_code

            with ThreadPoolExecutor(max_workers=5) as pool:
                codes = [
                    f.result(timeout=10)
                    for f in [pool.submit(burn_200, c1 if i % 2 == 0 else c2, i) for i in range(5)]
                ]
            assert codes.count(200) == 2
            assert codes.count(409) == 3

            q_race = c2.get(f"/api/v1/loyalty/{acc_race}").json()
            assert q_race["current_balance_points"] == 100
            assert q_race["total_burned_points"] == 400
            assert q_race["status"] == "ACTIVE"

            # 2. Arrival permutation convergence (ordered vs reverse vs random vs concurrent + pre-opening arrival)
            # Scenario specs: opening 500, earn 100 (S1), earn 250 (S2), burn 300 (S0), burn 600 (S2), earn 150 (S0)
            # Expected: opening=500, P={S0:150, S1:100, S2:250} -> 500 earned; N={S0:300, S2:600} -> 900 burned; bal=100
            base_events = [
                ("earn", 1, 100, t0 - timedelta(minutes=10)),
                ("earn", 2, 250, t0 - timedelta(minutes=9)),
                ("burn", 0, 300, t0 - timedelta(minutes=8)),
                ("burn", 2, 600, t0 - timedelta(minutes=7)),
                ("earn", 0, 150, t0 - timedelta(minutes=6)),
            ]

            accounts = {
                "ordered": f"ACC-P-ORD-{uuid.uuid4().hex[:6]}",
                "reverse": f"ACC-P-REV-{uuid.uuid4().hex[:6]}",
                "shuffled": f"ACC-P-SHF-{uuid.uuid4().hex[:6]}",
                "concurrent_pre_open": f"ACC-P-CON-{uuid.uuid4().hex[:6]}",
            }

            for mode_name, acc_id in accounts.items():
                if mode_name != "concurrent_pre_open":
                    assert (
                        c1.post(
                            f"/api/v1/loyalty/{acc_id}/opening-balance",
                            headers={"Idempotency-Key": f"open-{acc_id}"},
                            json={"points": 500},
                        ).status_code
                        == 201
                    )

                evs = [
                    (
                        _earn_ev(store_id=stores[s_idx], terminal_id="T1", account_id=acc_id, points=pts, occurred_at=ts)
                        if kind == "earn"
                        else _offline_burn_ev(store_id=stores[s_idx], terminal_id="T1", account_id=acc_id, points=pts, occurred_at=ts)
                    )
                    for kind, s_idx, pts, ts in base_events
                ]

                if mode_name == "reverse":
                    evs = list(reversed(evs))
                elif mode_name == "shuffled":
                    rng = random.Random(20261208)
                    rng.shuffle(evs)
                    evs.append(evs[1])  # duplicate delivery inside shuffled batch

                if mode_name == "concurrent_pre_open":
                    # Upload half via app1, half via app2 concurrently BEFORE opening-balance is set, then set opening=500!
                    cb = threading.Barrier(2, timeout=5)

                    def send_half(client: TestClient, part: list[dict]) -> None:
                        cb.wait()
                        r = client.post("/api/v1/events/batch", json={"events": part})
                        assert r.status_code == 200

                    with ThreadPoolExecutor(max_workers=2) as pool:
                        f_a = pool.submit(send_half, c1, evs[:3])
                        f_b = pool.submit(send_half, c2, evs[3:])
                        f_a.result(timeout=10)
                        f_b.result(timeout=10)

                    assert (
                        c2.post(
                            f"/api/v1/loyalty/{acc_id}/opening-balance",
                            headers={"Idempotency-Key": f"open-late-{acc_id}"},
                            json={"points": 500},
                        ).status_code
                        == 201
                    )
                else:
                    r = c1.post("/api/v1/events/batch", json={"events": evs})
                    assert r.status_code == 200
                    assert r.json()["accepted"] == len(base_events)

            expected_components = [
                {"store_id": stores[0], "earned_points": 150, "burned_points": 300},
                {"store_id": stores[1], "earned_points": 100, "burned_points": 0},
                {"store_id": stores[2], "earned_points": 250, "burned_points": 600},
            ]
            for acc_id in accounts.values():
                q = c1.get(f"/api/v1/loyalty/{acc_id}").json()
                assert q["opening_balance_points"] == 500
                assert q["has_opening_balance"] is True
                assert q["total_earned_points"] == 500
                assert q["total_burned_points"] == 900
                assert q["current_balance_points"] == 100
                assert q["status"] == "ACTIVE"
                assert q["debt_points"] == 0
                assert q["store_components"] == expected_components
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()

    # 3. Rebuild determinism parity for all loyalty events of concurrent_pre_open account
    target_acc = accounts["concurrent_pre_open"]
    gen2 = ProjectionGeneration(status="BUILDING")
    db_session.add(gen2)
    db_session.flush()

    ev_rows = (
        db_session.execute(
            select(EventLog)
            .where(EventLog.payload["account_id"].astext == target_acc)
            .order_by(EventLog.ledger_seq.asc())
        )
        .scalars()
        .all()
    )
    for ev in ev_rows:
        if ev.event_type == EventType.LOYALTY_OPENING_BALANCE.value:
            apply_loyalty_opening_balance_event(db_session, generation_id=gen2.generation_id, event_row=ev)
        elif ev.event_type in {EventType.LOYALTY_EARN.value, EventType.LOYALTY_BURN.value}:
            apply_loyalty_event(db_session, generation_id=gen2.generation_id, event_row=ev)
    db_session.flush()

    live_acc = db_session.execute(
        select(LoyaltyAccount).where(LoyaltyAccount.generation_id == 1, LoyaltyAccount.account_id == target_acc)
    ).scalar_one()
    rep_acc = db_session.execute(
        select(LoyaltyAccount).where(LoyaltyAccount.generation_id == gen2.generation_id, LoyaltyAccount.account_id == target_acc)
    ).scalar_one()
    assert (
        rep_acc.opening_balance_points,
        rep_acc.has_opening_balance,
        rep_acc.total_earned_points,
        rep_acc.total_burned_points,
        rep_acc.current_balance_points,
        rep_acc.status,
        rep_acc.debt_points,
    ) == (
        live_acc.opening_balance_points,
        live_acc.has_opening_balance,
        live_acc.total_earned_points,
        live_acc.total_burned_points,
        live_acc.current_balance_points,
        live_acc.status,
        live_acc.debt_points,
    )

    live_comps = [
        (c.store_id, c.earned_points, c.burned_points)
        for c in db_session.execute(
            select(LoyaltyComponent)
            .where(LoyaltyComponent.generation_id == 1, LoyaltyComponent.account_id == target_acc)
            .order_by(LoyaltyComponent.store_id)
        ).scalars()
    ]
    rep_comps = [
        (c.store_id, c.earned_points, c.burned_points)
        for c in db_session.execute(
            select(LoyaltyComponent)
            .where(LoyaltyComponent.generation_id == gen2.generation_id, LoyaltyComponent.account_id == target_acc)
            .order_by(LoyaltyComponent.store_id)
        ).scalars()
    ]
    assert rep_comps == live_comps

    live_audits = [
        (a.event_id, a.audit_type, a.points, a.balance_after_points, a.debt_after_points, a.store_id)
        for a in db_session.execute(
            select(LoyaltyAudit)
            .where(LoyaltyAudit.generation_id == 1, LoyaltyAudit.account_id == target_acc)
            .order_by(LoyaltyAudit.audit_id)
        ).scalars()
    ]
    rep_audits = [
        (a.event_id, a.audit_type, a.points, a.balance_after_points, a.debt_after_points, a.store_id)
        for a in db_session.execute(
            select(LoyaltyAudit)
            .where(LoyaltyAudit.generation_id == gen2.generation_id, LoyaltyAudit.account_id == target_acc)
            .order_by(LoyaltyAudit.audit_id)
        ).scalars()
    ]
    assert rep_audits == live_audits
    db_session.rollback()


from hypothesis import given, settings as hyp_settings, strategies as st  # noqa: E402


@hyp_settings(max_examples=12, deadline=None)
@given(
    opening=st.integers(min_value=0, max_value=5_000),
    ops=st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=2),
            st.sampled_from(["loyalty_earn", "loyalty_burn"]),
            st.integers(min_value=1, max_value=500),
        ),
        min_size=2,
        max_size=14,
    ),
    seed=st.integers(min_value=0, max_value=1_000_000),
)
def test_property_postgresql_loyalty_arrival_permutation_convergence(
    test_db_url: str,
    migrated_engine,
    opening: int,
    ops: list[tuple[int, str, int]],
    seed: int,
) -> None:
    """Ordered vs shuffled offline batch ingestion on real PostgreSQL converges identically."""
    suffix = uuid.uuid4().hex[:6]
    stores = [f"LP-{i}-{suffix}" for i in range(3)]
    t0 = datetime(2026, 12, 8, 17, 0, 0, tzinfo=timezone.utc)
    with Session(migrated_engine) as admin_sess:
        admin_sess.execute(
            pg_insert(Store)
            .values([{"store_id": s, "timezone": "UTC", "cutoff_minute": 120, "enabled": True} for s in stores])
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
        initialize_simulation_clock(admin_sess, t0)
        admin_sess.commit()

    rt_url = _runtime_db_url(test_db_url)
    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-loy-prop",
        )
    )
    acc_ordered = f"ACC-ORD-{uuid.uuid4().hex[:8]}"
    acc_shuffled = f"ACC-SHF-{uuid.uuid4().hex[:8]}"

    try:
        with TestClient(app) as client:
            for acc in (acc_ordered, acc_shuffled):
                assert (
                    client.post(
                        f"/api/v1/loyalty/{acc}/opening-balance",
                        headers={"Idempotency-Key": f"open-{acc}"},
                        json={"points": opening},
                    ).status_code
                    == 201
                )

            def make_batch(acc_id: str, op_list: list[tuple[int, int, str, int]]) -> list[dict]:
                evs = []
                for idx, s_idx, etype, pts in op_list:
                    payload = (
                        {"account_id": acc_id, "points": pts}
                        if etype == "loyalty_earn"
                        else {"account_id": acc_id, "points": pts, "mode": "offline"}
                    )
                    evs.append(
                        {
                            "event_id": str(uuid.uuid4()),
                            "event_type": etype,
                            "store_id": stores[s_idx],
                            "terminal_id": "T1",
                            "occurred_at": (t0 - timedelta(minutes=idx + 1)).isoformat(),
                            "payload": payload,
                        }
                    )
                return evs

            indexed_ops = [(i, s_idx, etype, pts) for i, (s_idx, etype, pts) in enumerate(ops)]
            rng = random.Random(seed)
            shuffled_ops = list(indexed_ops)
            rng.shuffle(shuffled_ops)

            evs_ordered = make_batch(acc_ordered, indexed_ops)
            evs_shuffled = make_batch(acc_shuffled, shuffled_ops)
            # Inject duplicate into shuffled stream
            evs_shuffled.append(evs_shuffled[0])

            r_ord = client.post("/api/v1/events/batch", json={"events": evs_ordered})
            r_shf = client.post("/api/v1/events/batch", json={"events": evs_shuffled})
            assert r_ord.status_code == 200 and r_ord.json()["accepted"] == len(ops)
            assert r_shf.status_code == 200 and r_shf.json()["accepted"] == len(ops) and r_shf.json()["duplicates"] == 1

            q_ord = client.get(f"/api/v1/loyalty/{acc_ordered}").json()
            q_shf = client.get(f"/api/v1/loyalty/{acc_shuffled}").json()
            for field in (
                "opening_balance_points",
                "total_earned_points",
                "total_burned_points",
                "current_balance_points",
                "status",
                "debt_points",
                "store_components",
            ):
                assert q_ord[field] == q_shf[field]
    finally:
        app.state.engine.dispose()
        with Session(migrated_engine) as admin_sess:
            admin_sess.execute(
                text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
            )
            admin_sess.commit()
