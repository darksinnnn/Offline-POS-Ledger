"""PostgreSQL integration and two-replica concurrency tests for M3 Gift Card Ledger."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.models import (
    EventLog,
    GiftCard,
    GiftCardAudit,
    GiftCardLease,
    GiftCardLeaseSequence,
    ProjectionGeneration,
    Store,
)
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from app.projections.giftcards_writer import (
    apply_giftcard_load_event,
    apply_giftcard_redeem_event,
    apply_offline_allowance_issued_event,
    apply_offline_allowance_released_event,
)
from app.schemas.common import EventType
from harness.clock_control import advance_simulation_clock_by, initialize_simulation_clock


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


def _create_m3_stores(db_session: Session, count: int = 5) -> list[str]:
    suffix = uuid.uuid4().hex[:6]
    sids = [f"M3-S{i}-{suffix}" for i in range(1, count + 1)]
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


def _offline_redeem_ev(
    *,
    store_id: str,
    terminal_id: str,
    card_id: str,
    lease_id: str,
    amount_minor: int,
    occurred_at: datetime,
    lease_seq: int = 1,
    event_id: uuid.UUID | None = None,
) -> dict:
    return {
        "event_id": str(event_id or uuid.uuid4()),
        "event_type": "giftcard_redeem",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": occurred_at.isoformat(),
        "payload": {
            "card_id": card_id,
            "amount_minor": amount_minor,
            "mode": "offline",
            "lease_id": lease_id,
            "lease_seq": lease_seq,
        },
    }


def test_giftcard_load_idempotency_policy_and_overspend_recovery(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m3_stores(db_session, 2)
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    card_id = f"GC-LOAD-{uuid.uuid4().hex[:8]}"
    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=_runtime_db_url(test_db_url),
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-m3",
        )
    )

    try:
        with TestClient(app) as client:
            # Missing policy on initial load -> 422
            bad_init = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-bad"},
                json={"amount_minor": 1000},
            )
            assert bad_init.status_code == 422

            # Initial load -> 201
            r1 = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-init"},
                json={"amount_minor": 1000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
            )
            assert r1.status_code == 201
            assert r1.json()["current_balance_minor"] == 1000
            assert r1.json()["created"] is True

            # Exact replay of initial load -> returns identical 201 without doubling balance
            r1_dup = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-init"},
                json={"amount_minor": 1000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
            )
            assert r1_dup.status_code == 201
            assert r1_dup.json() == r1.json()

            # Same Idempotency-Key with changed payload -> 409 IDEMPOTENCY_KEY_REUSE
            r1_conflict = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-init"},
                json={"amount_minor": 1500, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
            )
            assert r1_conflict.status_code == 409
            assert r1_conflict.json()["error"] == "IDEMPOTENCY_KEY_REUSE"

            # Subsequent load -> 200
            r2 = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-load-2"},
                json={"amount_minor": 2000},
            )
            assert r2.status_code == 200
            assert r2.json()["current_balance_minor"] == 3000
            assert r2.json()["created"] is False

            # Issue lease 2500 on store 1, spend 3500? No, spend 2500 after online spend 1000?
            # Online spend 500 -> balance 2500; lease 2500 + 2500? Let's test overspend via 3000 balance:
            # First issue two leases of 2500 across stores 1 & 2, spend both -> balance -2000 (OVERSPENT)
            exp = t0 + timedelta(hours=6)
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/allowances",
                    headers={"Idempotency-Key": "k-l1"},
                    json={"lease_id": f"L1-{card_id}", "store_id": stores[0], "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "k-l2"},
                    json={"lease_id": f"L2-{card_id}", "store_id": stores[1], "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )
            # Advance simulation clock past offline redemption occurred_at (+6m) before terminal sync
            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            sync_resp = client.post(
                "/api/v1/events/batch",
                json={
                    "events": [
                        _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=2500, occurred_at=t0 + timedelta(minutes=5)),
                        _offline_redeem_ev(store_id=stores[1], terminal_id="T1", card_id=card_id, lease_id=f"L2-{card_id}", amount_minor=2500, occurred_at=t0 + timedelta(minutes=6)),
                    ]
                },
            )
            assert sync_resp.status_code == 200
            assert sync_resp.json()["accepted"] == 2
            assert sync_resp.json()["flagged"] == 1

            q_over = client.get(f"/api/v1/giftcards/{card_id}").json()
            assert q_over["current_balance_minor"] == -2000
            assert q_over["is_overspent"] is True
            assert q_over["overspend_minor"] == 2000
            assert any(a["audit_type"] == "OVERSPENT" and a["overspend_minor"] == 2000 for a in q_over["audit_history"])

            # Load after overspending restores positive balance, clears flag, keeps historical OVERSPENT audit
            r_heal = client.post(
                f"/api/v1/giftcards/{card_id}/load",
                headers={"Idempotency-Key": "k-heal"},
                json={"amount_minor": 2500},
            )
            assert r_heal.status_code == 200
            assert r_heal.json()["current_balance_minor"] == 500
            assert r_heal.json()["status"] == "ACTIVE"
            assert r_heal.json()["overspend_minor"] == 0

            q_healed = client.get(f"/api/v1/giftcards/{card_id}").json()
            assert q_healed["is_overspent"] is False
            assert q_healed["overspend_minor"] == 0
            audit_types = [a["audit_type"] for a in q_healed["audit_history"]]
            assert "OVERSPENT" in audit_types
            assert "OVERSPEND_CLEARED" in audit_types
    finally:
        app.state.engine.dispose()


def test_3000_balance_2000_emax_2500_store_cap_multi_store_and_rebuild_parity(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m3_stores(db_session, 5)
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    card_id = f"GC-CAP-{uuid.uuid4().hex[:8]}"
    other_card_id = f"GC-OTHER-{uuid.uuid4().hex[:8]}"
    exp = t0 + timedelta(hours=6)
    rt_url = _runtime_db_url(test_db_url)
    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-cap",
        )
    )

    try:
        with TestClient(app) as client:
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/load",
                    headers={"Idempotency-Key": "init"},
                    json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/api/v1/giftcards/{other_card_id}/load",
                    headers={"Idempotency-Key": "init-other"},
                    json={"amount_minor": 500, "max_exposure_minor": 0, "max_store_allowance_minor": 500},
                ).status_code
                == 201
            )

            # Store 1 T1 gets 2500; Store 1 T2 tries to get 500 -> rejected STORE_ALLOWANCE_EXCEEDED
            l1 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "l1"},
                json={"lease_id": f"L1-{card_id}", "store_id": stores[0], "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
            )
            assert l1.status_code == 201
            assert l1.json()["spendable_online_minor"] == 500

            l1_t2 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "l1-t2"},
                json={"lease_id": f"L1T2-{card_id}", "store_id": stores[0], "terminal_id": "T2", "allowance_minor": 500, "expires_at": exp.isoformat()},
            )
            assert l1_t2.status_code == 409
            assert l1_t2.json()["error"] == "STORE_ALLOWANCE_EXCEEDED"

            # Same terminal T1 cannot refresh/reset an existing live lease
            l1_refresh = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "l1-refresh"},
                json={"lease_id": f"L1R-{card_id}", "store_id": stores[0], "terminal_id": "T1", "allowance_minor": 1000, "expires_at": (exp + timedelta(hours=1)).isoformat()},
            )
            assert l1_refresh.status_code == 409
            assert l1_refresh.json()["error"] == "LIVE_LEASE_EXISTS"

            # Store 2 T1 gets 2500 -> total reserved = 5000 == 3000 + 2000; online spendable = 0
            l2 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "l2"},
                json={"lease_id": f"L2-{card_id}", "store_id": stores[1], "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
            )
            assert l2.status_code == 201
            assert l2.json()["spendable_online_minor"] == 0

            # Store 3 T1 fails with INSUFFICIENT_EXPOSURE_CAPACITY
            l3 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "l3"},
                json={"lease_id": f"L3-{card_id}", "store_id": stores[2], "terminal_id": "T1", "allowance_minor": 1000, "expires_at": exp.isoformat()},
            )
            assert l3.status_code == 409
            assert l3.json()["error"] == "INSUFFICIENT_EXPOSURE_CAPACITY"

            # Online redeem while 5000 is reserved against 3000 balance -> 409 INSUFFICIENT_FUNDS
            on_fail = client.post(
                f"/api/v1/giftcards/{card_id}/redeem-online",
                headers={"Idempotency-Key": "on-1"},
                json={"amount_minor": 100},
            )
            assert on_fail.status_code == 409
            assert on_fail.json()["error"] == "INSUFFICIENT_FUNDS"

            # Advance simulation clock past ev_p1 (+10m) for first partial offline sync
            advance_simulation_clock_by(db_session, timedelta(minutes=15))
            db_session.commit()

            # Partial offline sync on L1 (1000) then subsequent sync (1500), plus L2 (2500) -> balance -2000
            dup_eid = uuid.uuid4()
            ev_p1 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=1000, occurred_at=t0 + timedelta(minutes=10), lease_seq=1, event_id=dup_eid)
            assert client.post("/api/v1/events/batch", json={"events": [ev_p1]}).json()["accepted"] == 1
            # Duplicate offline event replay -> duplicate, no double debit
            r_dup = client.post("/api/v1/events/batch", json={"events": [ev_p1]}).json()
            assert r_dup["duplicates"] == 1 and r_dup["accepted"] == 0

            # Advance past exp (6h) within reconciliation window so ev_at_expiry reaches lease validation
            advance_simulation_clock_by(db_session, timedelta(hours=6))
            db_session.commit()

            ev_p2 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=1500, occurred_at=t0 + timedelta(minutes=20), lease_seq=2)
            ev_s2 = _offline_redeem_ev(store_id=stores[1], terminal_id="T1", card_id=card_id, lease_id=f"L2-{card_id}", amount_minor=2500, occurred_at=t0 + timedelta(minutes=30), lease_seq=1)
            # Over-lease redemption (+1) -> rejected OFFLINE_ALLOWANCE_EXCEEDED
            ev_over = _offline_redeem_ev(store_id=stores[1], terminal_id="T1", card_id=card_id, lease_id=f"L2-{card_id}", amount_minor=1, occurred_at=t0 + timedelta(minutes=35), lease_seq=2)
            # Wrong terminal / wrong store / wrong lease -> rejected
            ev_wrong_term = _offline_redeem_ev(store_id=stores[0], terminal_id="T99", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=100, occurred_at=t0 + timedelta(minutes=15), lease_seq=99)
            ev_wrong_card = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=other_card_id, lease_id=f"L1-{card_id}", amount_minor=100, occurred_at=t0 + timedelta(minutes=15), lease_seq=98)
            ev_before_issue = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=100, occurred_at=t0 - timedelta(seconds=1), lease_seq=3)
            ev_at_expiry = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=f"L1-{card_id}", amount_minor=100, occurred_at=exp, lease_seq=4)

            batch2 = client.post(
                "/api/v1/events/batch",
                json={"events": [ev_p2, ev_s2, ev_over, ev_wrong_term, ev_wrong_card, ev_before_issue, ev_at_expiry]},
            ).json()
            assert batch2["accepted"] == 2
            assert batch2["rejected"] == 5
            assert batch2["flagged"] == 1
            assert [i["reason"] for i in batch2["items"][2:]] == [
                "OFFLINE_ALLOWANCE_EXCEEDED",
                "LEASE_TERMINAL_MISMATCH",
                "LEASE_CARD_MISMATCH",
                "REDEMPTION_BEFORE_LEASE_ISSUED",
                "OFFLINE_LEASE_EXPIRED",
            ]

            summary = client.get(f"/api/v1/giftcards/{card_id}").json()
            assert summary["current_balance_minor"] == -2000
            assert summary["overspend_minor"] == 2000
            assert summary["total_active_lease_allowance_minor"] == 0
    finally:
        app.state.engine.dispose()

    # Rebuild determinism: replay all giftcard events for card_id into shadow generation
    gen2 = ProjectionGeneration(status="BUILDING")
    db_session.add(gen2)
    db_session.flush()

    card_events = (
        db_session.execute(
            select(EventLog)
            .where(EventLog.payload["card_id"].astext == card_id)
            .order_by(EventLog.ledger_seq.asc())
        )
        .scalars()
        .all()
    )
    for ev in card_events:
        if ev.event_type == EventType.GIFTCARD_LOAD.value:
            apply_giftcard_load_event(db_session, generation_id=gen2.generation_id, event_row=ev)
        elif ev.event_type == EventType.OFFLINE_ALLOWANCE_ISSUED.value:
            apply_offline_allowance_issued_event(db_session, generation_id=gen2.generation_id, event_row=ev)
        elif ev.event_type == EventType.OFFLINE_ALLOWANCE_RELEASED.value:
            apply_offline_allowance_released_event(db_session, generation_id=gen2.generation_id, event_row=ev)
        elif ev.event_type == EventType.GIFTCARD_REDEEM.value:
            apply_giftcard_redeem_event(db_session, generation_id=gen2.generation_id, event_row=ev)
    db_session.flush()

    live_card = db_session.execute(
        select(GiftCard).where(GiftCard.generation_id == 1, GiftCard.card_id == card_id)
    ).scalar_one()
    rep_card = db_session.execute(
        select(GiftCard).where(GiftCard.generation_id == gen2.generation_id, GiftCard.card_id == card_id)
    ).scalar_one()
    assert (rep_card.current_balance_minor, rep_card.status, rep_card.overspend_minor) == (
        live_card.current_balance_minor,
        live_card.status,
        live_card.overspend_minor,
    )

    live_leases = [
        (l.lease_id, l.remaining_allowance_minor, l.cumulative_redeemed_minor, l.status, l.finalized_seq)
        for l in db_session.execute(
            select(GiftCardLease)
            .where(GiftCardLease.generation_id == 1, GiftCardLease.card_id == card_id)
            .order_by(GiftCardLease.lease_id)
        ).scalars()
    ]
    rep_leases = [
        (l.lease_id, l.remaining_allowance_minor, l.cumulative_redeemed_minor, l.status, l.finalized_seq)
        for l in db_session.execute(
            select(GiftCardLease)
            .where(GiftCardLease.generation_id == gen2.generation_id, GiftCardLease.card_id == card_id)
            .order_by(GiftCardLease.lease_id)
        ).scalars()
    ]
    assert rep_leases == live_leases

    live_seqs = [
        (s.lease_id, s.lease_seq, s.event_id, s.outcome_status)
        for s in db_session.execute(
            select(GiftCardLeaseSequence)
            .join(
                GiftCardLease,
                (GiftCardLease.generation_id == GiftCardLeaseSequence.generation_id)
                & (GiftCardLease.lease_id == GiftCardLeaseSequence.lease_id),
            )
            .where(GiftCardLease.generation_id == 1, GiftCardLease.card_id == card_id)
            .order_by(GiftCardLeaseSequence.lease_id, GiftCardLeaseSequence.lease_seq)
        ).scalars()
    ]
    rep_seqs = [
        (s.lease_id, s.lease_seq, s.event_id, s.outcome_status)
        for s in db_session.execute(
            select(GiftCardLeaseSequence)
            .join(
                GiftCardLease,
                (GiftCardLease.generation_id == GiftCardLeaseSequence.generation_id)
                & (GiftCardLease.lease_id == GiftCardLeaseSequence.lease_id),
            )
            .where(GiftCardLease.generation_id == gen2.generation_id, GiftCardLease.card_id == card_id)
            .order_by(GiftCardLeaseSequence.lease_id, GiftCardLeaseSequence.lease_seq)
        ).scalars()
    ]
    assert rep_seqs == live_seqs
    assert len(live_seqs) == 6  # L1: 1,2,3,4; L2: 1,2 (wrong-terminal & wrong-card do not pollute owner seqs)
    db_session.rollback()


def test_reconciliation_deadline_boundaries_scheduler_release_and_manual_race(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m3_stores(db_session, 2)
    t0 = datetime(2026, 12, 8, 10, 0, 0, tzinfo=timezone.utc)
    exp = t0 + timedelta(hours=6)
    deadline = exp + timedelta(hours=48)

    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    sim_settings = Settings(
        _env_file=None,
        database_url=rt_url,
        deployment_profile="test",
        app_simulation_mode=True,
        replica_id="api1-dead",
    )
    app = create_app(settings=sim_settings)
    card_id = f"GC-DL-{uuid.uuid4().hex[:8]}"
    l_at_dl = f"L-DL-{card_id}"
    l_race = f"L-RACE-{card_id}"

    try:
        with TestClient(app) as client:
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/load",
                    headers={"Idempotency-Key": "init"},
                    json={"amount_minor": 5000, "max_exposure_minor": 0, "max_store_allowance_minor": 2000},
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "la"},
                    json={"lease_id": l_at_dl, "store_id": stores[0], "terminal_id": "T1", "allowance_minor": 2000, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "lb"},
                    json={"lease_id": l_race, "store_id": stores[1], "terminal_id": "T1", "allowance_minor": 2000, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )

            # Advance to expires_at: lease becomes AWAITING_RECONCILIATION, still reserves 4000 (online spendable = 1000)
            advance_simulation_clock_by(db_session, exp - t0)
            db_session.commit()

            shell = SchedulerShell(
                settings=Settings(
                    _env_file=None,
                    database_url=rt_url,
                    deployment_profile="test",
                    app_simulation_mode=True,
                    replica_id="sched-m3",
                    scheduler_lock_key=20261298,
                )
            )
            try:
                assert shell.run_tick() is True
                q_await = client.get(f"/api/v1/giftcards/{card_id}").json()
                assert q_await["spendable_online_minor"] == 1000
                assert all(l["status"] == "AWAITING_RECONCILIATION" for l in q_await["terminal_leases"])

                # Advance to 1s BEFORE deadline -> upload accepted; advance to EXACTLY deadline -> upload accepted; scheduler does NOT release
                advance_simulation_clock_by(db_session, (deadline - timedelta(seconds=1)) - exp)
                db_session.commit()
                ev_before = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_at_dl, amount_minor=400, occurred_at=exp - timedelta(minutes=1), lease_seq=1)
                assert client.post("/api/v1/events/batch", json={"events": [ev_before]}).json()["accepted"] == 1

                advance_simulation_clock_by(db_session, timedelta(seconds=1))  # == deadline
                db_session.commit()
                assert shell.run_tick() is True  # must NOT release at equality!
                ev_exact = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_at_dl, amount_minor=600, occurred_at=exp - timedelta(minutes=1), lease_seq=2)
                assert client.post("/api/v1/events/batch", json={"events": [ev_exact]}).json()["accepted"] == 1

                # Expired lease cannot be reused / refreshed while AWAITING_RECONCILIATION
                reuse_attempt = client.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "reuse-await"},
                    json={"lease_id": f"L-NEW-{card_id}", "store_id": stores[0], "terminal_id": "T1", "allowance_minor": 500, "expires_at": (deadline + timedelta(hours=6)).isoformat()},
                )
                assert reuse_attempt.status_code == 409
                assert reuse_attempt.json()["error"] == "LIVE_LEASE_EXISTS"

                # Advance 1s PAST deadline -> upload rejected; race scheduler vs manual release on l_race!
                advance_simulation_clock_by(db_session, timedelta(seconds=1))
                db_session.commit()
                ev_after = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_at_dl, amount_minor=100, occurred_at=exp - timedelta(minutes=1), lease_seq=3)
                r_after = client.post("/api/v1/events/batch", json={"events": [ev_after]}).json()
                assert r_after["rejected"] == 1
                assert r_after["items"][0]["reason"] == "RECONCILIATION_DEADLINE_EXCEEDED"

                # Race scheduler tick vs explicit terminal finalization release on l_race
                b_rel = threading.Barrier(2, timeout=5)

                def run_sched() -> None:
                    b_rel.wait()
                    shell.run_tick()

                def run_manual() -> dict:
                    b_rel.wait()
                    r = client.post(
                        f"/api/v1/giftcards/{card_id}/leases/{l_race}/release",
                        headers={"Idempotency-Key": "man-rel-1"},
                        json={
                            "store_id": stores[1],
                            "terminal_id": "T1",
                            "terminal_finalized": True,
                            "final_seq": 0,
                            "finalized_at": (exp + timedelta(minutes=1)).isoformat(),
                        },
                    )
                    assert r.status_code == 200
                    return r.json()

                with ThreadPoolExecutor(max_workers=2) as pool:
                    f1 = pool.submit(run_sched)
                    f2 = pool.submit(run_manual)
                    f1.result(timeout=10)
                    manual_res = f2.result(timeout=10)
                assert manual_res["status"] == "RELEASED"

                # Repeated scheduler tick releases nothing more
                shell.run_tick()

                # Exactly 1 offline_allowance_released event per lease (2 total)
                rel_events = db_session.execute(
                    select(EventLog).where(
                        EventLog.event_type == EventType.OFFLINE_ALLOWANCE_RELEASED.value,
                        EventLog.payload["card_id"].astext == card_id,
                    )
                ).scalars().all()
                assert len(rel_events) == 2

                # Online spendable restored: 5000 - (400 + 600) = 4000, reserved = 0
                q_final = client.get(f"/api/v1/giftcards/{card_id}").json()
                assert q_final["current_balance_minor"] == 4000
                assert q_final["total_active_lease_allowance_minor"] == 0
                assert q_final["spendable_online_minor"] == 4000
            finally:
                shell.close()
    finally:
        app.state.engine.dispose()


def test_two_replica_concurrent_online_redeem_and_allowance_races(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_m3_stores(db_session, 5)
    t0 = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    exp = t0 + timedelta(hours=6)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-gc-race")
    )
    app2 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api2-gc-race")
    )

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # 1. Concurrent online redemptions: balance 1000, 4 concurrent requests for 400 each -> max 2 succeed (800 <= 1000)
            card_on = f"GC-ONRACE-{uuid.uuid4().hex[:8]}"
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_on}/load",
                    headers={"Idempotency-Key": "init-on"},
                    json={"amount_minor": 1000, "max_exposure_minor": 500, "max_store_allowance_minor": 500},
                ).status_code
                == 201
            )

            b_on = threading.Barrier(4, timeout=5)

            def try_online(client: TestClient, idx: int) -> int:
                b_on.wait()
                r = client.post(
                    f"/api/v1/giftcards/{card_on}/redeem-online",
                    headers={"Idempotency-Key": f"on-race-{idx}"},
                    json={"amount_minor": 400},
                )
                return r.status_code

            with ThreadPoolExecutor(max_workers=4) as pool:
                statuses = [
                    f.result(timeout=10)
                    for f in [pool.submit(try_online, c1 if i % 2 == 0 else c2, i) for i in range(4)]
                ]
            assert statuses.count(200) == 2
            assert statuses.count(409) == 2
            assert c1.get(f"/api/v1/giftcards/{card_on}").json()["current_balance_minor"] == 200

            # 2. Concurrent allowance issuance across 5 stores: balance 3000, Emax 2000 (total cap 5000), store cap 2000
            card_lease = f"GC-LRACE-{uuid.uuid4().hex[:8]}"
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_lease}/load",
                    headers={"Idempotency-Key": "init-lr"},
                    json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2000},
                ).status_code
                == 201
            )

            b_lease = threading.Barrier(5, timeout=5)

            def try_lease(client: TestClient, idx: int) -> int:
                b_lease.wait()
                r = client.post(
                    f"/api/v1/giftcards/{card_lease}/leases",
                    headers={"Idempotency-Key": f"lr-{idx}"},
                    json={
                        "lease_id": f"LR-{card_lease}-{idx}",
                        "store_id": stores[idx],
                        "terminal_id": "T1",
                        "allowance_minor": 2000,
                        "expires_at": exp.isoformat(),
                    },
                )
                return r.json()["original_allowance_minor"] if r.status_code == 201 else 0

            with ThreadPoolExecutor(max_workers=5) as pool:
                granted_list = [
                    f.result(timeout=10)
                    for f in [pool.submit(try_lease, c1 if i % 2 == 0 else c2, i) for i in range(5)]
                ]
            assert sum(granted_list) == 5000  # 3000 + 2000 exact cap!

            # Offline redemption across the active stores up to granted amounts preserves balance >= -2000
            q_lr = c1.get(f"/api/v1/giftcards/{card_lease}").json()
            assert q_lr["total_active_lease_allowance_minor"] == 5000
            redeem_evs = [
                _offline_redeem_ev(
                    store_id=l["store_id"],
                    terminal_id=l["terminal_id"],
                    card_id=card_lease,
                    lease_id=l["lease_id"],
                    amount_minor=l["original_allowance_minor"],
                    occurred_at=t0 + timedelta(minutes=5),
                )
                for l in q_lr["terminal_leases"]
            ]
            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()
            sync_all = c2.post("/api/v1/events/batch", json={"events": redeem_evs})
            assert sync_all.status_code == 200
            assert sync_all.json()["accepted"] == len(redeem_evs)
            q_after = c1.get(f"/api/v1/giftcards/{card_lease}").json()
            assert q_after["current_balance_minor"] == -2000
            assert q_after["is_overspent"] is True
            assert q_after["overspend_minor"] == 2000
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_terminal_finalization_sequence_completeness_and_idempotency(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Verify monotonic lease-scoped lease_seq high-watermark enforcement on early lease release."""
    stores = _create_m3_stores(db_session, 2)
    t0 = datetime(2026, 12, 8, 13, 0, 0, tzinfo=timezone.utc)
    exp = t0 + timedelta(hours=6)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-fin",
        )
    )
    app2 = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api2-fin",
        )
    )
    card_id = f"GC-FIN-{uuid.uuid4().hex[:8]}"
    l_fin = f"LFIN-{card_id}"
    l_zero = f"LZERO-{card_id}"

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_id}/load",
                    headers={"Idempotency-Key": "init-fin"},
                    json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
                ).status_code
                == 201
            )
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "l-fin"},
                    json={
                        "lease_id": l_fin,
                        "store_id": stores[0],
                        "terminal_id": "T1",
                        "allowance_minor": 2500,
                        "expires_at": exp.isoformat(),
                    },
                ).status_code
                == 201
            )
            assert (
                c2.post(
                    f"/api/v1/giftcards/{card_id}/leases",
                    headers={"Idempotency-Key": "l-zero"},
                    json={
                        "lease_id": l_zero,
                        "store_id": stores[1],
                        "terminal_id": "T1",
                        "allowance_minor": 2000,
                        "expires_at": exp.isoformat(),
                    },
                ).status_code
                == 201
            )

            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            # 1. Incomplete finalization before any seq arrives -> 409 INCOMPLETE_OFFLINE_SEQUENCE; nothing released
            inc0 = c1.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-try-0"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 1,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert inc0.status_code == 409
            assert inc0.json()["error"] == "INCOMPLETE_OFFLINE_SEQUENCE"
            assert c1.get(f"/api/v1/giftcards/{card_id}").json()["total_active_lease_allowance_minor"] == 4500

            # 2. Zero-transaction finalization (final_seq=0) releases unused 2000 immediately & idempotently
            rel_zero = c2.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_zero}/release",
                headers={"Idempotency-Key": "zero-rel-1"},
                json={
                    "store_id": stores[1],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 0,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert rel_zero.status_code == 200
            assert rel_zero.json()["status"] == "RELEASED"
            assert rel_zero.json()["finalized_seq"] == 0
            assert rel_zero.json()["already_released"] is False
            assert c1.get(f"/api/v1/giftcards/{card_id}").json()["spendable_online_minor"] == 500

            # Different key with same final_seq=0 is idempotent; conflicting final_seq=1 returns 409
            rel_zero_repeat = c1.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_zero}/release",
                headers={"Idempotency-Key": "zero-rel-2"},
                json={
                    "store_id": stores[1],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 0,
                    "finalized_at": (t0 + timedelta(minutes=11)).isoformat(),
                },
            )
            assert rel_zero_repeat.status_code == 200
            assert rel_zero_repeat.json()["already_released"] is True

            rel_zero_bad = c1.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_zero}/release",
                headers={"Idempotency-Key": "zero-rel-bad"},
                json={
                    "store_id": stores[1],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 1,
                    "finalized_at": (t0 + timedelta(minutes=11)).isoformat(),
                },
            )
            assert rel_zero_bad.status_code == 409
            assert rel_zero_bad.json()["error"] == "FINALIZATION_SEQ_CONFLICT"

            # 3. Out-of-order ingestion on l_fin: seq=1 and seq=3 arrive, seq=2 is missing
            ev1 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_fin, amount_minor=600, occurred_at=t0 + timedelta(minutes=2), lease_seq=1)
            ev3 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_fin, amount_minor=500, occurred_at=t0 + timedelta(minutes=4), lease_seq=3)
            # Conflicting new event_id trying to reuse lease_seq=1 -> rejected DUPLICATE_LEASE_SEQ
            ev1_dup_seq = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_fin, amount_minor=100, occurred_at=t0 + timedelta(minutes=2), lease_seq=1)

            b_gap = c1.post("/api/v1/events/batch", json={"events": [ev1, ev3, ev1_dup_seq]}).json()
            assert b_gap["accepted"] == 2
            assert b_gap["rejected"] == 1
            assert b_gap["items"][2]["reason"] == "DUPLICATE_LEASE_SEQ"

            # Finalizing at final_seq=3 fails because seq=2 is missing; allowance NOT released
            gap_fail = c2.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-gap-3"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 3,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert gap_fail.status_code == 409
            assert gap_fail.json()["error"] == "INCOMPLETE_OFFLINE_SEQUENCE"

            # Finalizing below max ingested (final_seq=1 < 3) also fails
            low_fail = c1.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-low-1"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 1,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert low_fail.status_code == 409
            assert low_fail.json()["error"] == "FINALIZATION_SEQ_BELOW_INGESTED"
            assert c1.get(f"/api/v1/giftcards/{card_id}").json()["total_active_lease_allowance_minor"] == 1400

            # 4. Ingest missing seq=2 (400 minor), then retry final_seq=3 -> RELEASED (unused 1000 freed)
            ev2 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_fin, amount_minor=400, occurred_at=t0 + timedelta(minutes=3), lease_seq=2)
            assert c2.post("/api/v1/events/batch", json={"events": [ev2]}).json()["accepted"] == 1

            fin_ok = c1.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-ok-3"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 3,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert fin_ok.status_code == 200
            assert fin_ok.json()["status"] == "RELEASED"
            assert fin_ok.json()["release_reason"] == "RECONCILED"
            assert fin_ok.json()["finalized_seq"] == 3
            assert fin_ok.json()["already_released"] is False

            # Repeated finalization with same Idempotency-Key AND with new Idempotency-Key both stay idempotent
            fin_same_key = c2.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-ok-3"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 3,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert fin_same_key.status_code == 200
            assert fin_same_key.json() == fin_ok.json()

            fin_new_key = c2.post(
                f"/api/v1/giftcards/{card_id}/leases/{l_fin}/release",
                headers={"Idempotency-Key": "fin-ok-3-dup"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 3,
                    "finalized_at": (t0 + timedelta(minutes=12)).isoformat(),
                },
            )
            assert fin_new_key.status_code == 200
            assert fin_new_key.json()["already_released"] is True
            assert fin_new_key.json()["finalized_seq"] == 3

            # Late seq=4 after finalization is rejected LEASE_ALREADY_RELEASED
            ev4 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l_fin, amount_minor=100, occurred_at=t0 + timedelta(minutes=5), lease_seq=4)
            late_r = c1.post("/api/v1/events/batch", json={"events": [ev4]}).json()
            assert late_r["rejected"] == 1
            assert late_r["items"][0]["reason"] == "LEASE_ALREADY_RELEASED"

            q_end = c2.get(f"/api/v1/giftcards/{card_id}").json()
            assert q_end["current_balance_minor"] == 1500
            assert q_end["total_active_lease_allowance_minor"] == 0
            assert q_end["spendable_online_minor"] == 1500
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_aptos_40_card_five_store_concurrent_scenario(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Original 40-card stress scenario across 5 stores, 2 real app replicas, and PostgreSQL."""
    num_cards = 40
    initial_balance = 3000
    max_exposure = 2000
    per_store_cap = 2500
    stores = _create_m3_stores(db_session, 5)
    t0 = datetime(2026, 12, 8, 14, 0, 0, tzinfo=timezone.utc)
    exp = t0 + timedelta(hours=6)
    deadline = exp + timedelta(hours=48)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-aptos40",
        )
    )
    app2 = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api2-aptos40",
        )
    )

    suffix = uuid.uuid4().hex[:6]
    cards = [f"GC40-{i:02d}-{suffix}" for i in range(num_cards)]
    expected_overspent_cards = set(cards[:30])
    partial_cards = set(cards[30:])

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # 1. Load all 40 gift cards with balance=3000, max_exposure=2000, per_store_cap=2500
            def load_one(idx: int) -> None:
                client = c1 if idx % 2 == 0 else c2
                r = client.post(
                    f"/api/v1/giftcards/{cards[idx]}/load",
                    headers={"Idempotency-Key": f"init-{cards[idx]}"},
                    json={
                        "amount_minor": initial_balance,
                        "max_exposure_minor": max_exposure,
                        "max_store_allowance_minor": per_store_cap,
                    },
                )
                assert r.status_code == 201

            with ThreadPoolExecutor(max_workers=10) as pool:
                for fut in [pool.submit(load_one, i) for i in range(num_cards)]:
                    fut.result(timeout=15)

            # 2. Five stores concurrently attempt 2500 allowance issuance on every card
            granted_by_card: dict[str, list[dict]] = {cid: [] for cid in cards}
            lease_lock = threading.Lock()

            def race_five_stores(card_idx: int) -> None:
                cid = cards[card_idx]
                barrier = threading.Barrier(5, timeout=10)

                def try_store(s_idx: int) -> None:
                    client = c1 if (card_idx + s_idx) % 2 == 0 else c2
                    barrier.wait()
                    r = client.post(
                        f"/api/v1/giftcards/{cid}/leases",
                        headers={"Idempotency-Key": f"lease-{cid}-S{s_idx}"},
                        json={
                            "lease_id": f"L40-{cid}-S{s_idx}",
                            "store_id": stores[s_idx],
                            "terminal_id": "T1",
                            "allowance_minor": per_store_cap,
                            "expires_at": exp.isoformat(),
                        },
                    )
                    if r.status_code == 201:
                        with lease_lock:
                            granted_by_card[cid].append(r.json())
                    else:
                        assert r.status_code == 409
                        assert r.json()["error"] in {
                            "INSUFFICIENT_EXPOSURE_CAPACITY",
                            "STORE_ALLOWANCE_EXCEEDED",
                        }

                with ThreadPoolExecutor(max_workers=5) as inner:
                    for fut in [inner.submit(try_store, s) for s in range(5)]:
                        fut.result(timeout=15)

            # Execute across batches of 4 cards concurrently (20 concurrent requests) to stress PG locks cleanly
            with ThreadPoolExecutor(max_workers=4) as outer:
                for fut in [outer.submit(race_five_stores, i) for i in range(num_cards)]:
                    fut.result(timeout=30)

            # Check DB invariants immediately after concurrent lease issuance
            for cid in cards:
                card_leases = granted_by_card[cid]
                assert len(card_leases) == 2
                assert sum(l["original_allowance_minor"] for l in card_leases) == 5000
                for l in card_leases:
                    assert l["original_allowance_minor"] <= per_store_cap

            lease_rows_post_issue = db_session.execute(
                select(
                    GiftCardLease.card_id,
                    GiftCardLease.store_id,
                    func.sum(GiftCardLease.remaining_allowance_minor),
                )
                .where(GiftCardLease.generation_id == 1, GiftCardLease.card_id.in_(cards), GiftCardLease.status != "RELEASED")
                .group_by(GiftCardLease.card_id, GiftCardLease.store_id)
            ).all()
            per_card_reserved: dict[str, int] = {cid: 0 for cid in cards}
            for r_cid, _r_sid, r_sum in lease_rows_post_issue:
                assert int(r_sum) <= per_store_cap
                per_card_reserved[r_cid] += int(r_sum)
            for cid in cards:
                assert per_card_reserved[cid] <= initial_balance + max_exposure

            # 3. Advance clock by +10m; submit 2+ concurrent offline terminal redemptions per card + duplicate replays
            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            expected_unique_debit: dict[str, int] = {cid: 0 for cid in cards}
            expected_accepted_count: dict[str, int] = {cid: 0 for cid in cards}
            dup_events_by_card: dict[str, list[dict]] = {cid: [] for cid in cards}
            batch_responses: list[dict] = []
            resp_lock = threading.Lock()

            def sync_card_concurrently(card_idx: int) -> None:
                cid = cards[card_idx]
                leases = granted_by_card[cid]
                assert len(leases) == 2
                is_full_overspend = cid in expected_overspent_cards
                # Split each lease into 2 offline transactions + duplicates; add an over-allowance seq=3 on full cards
                if is_full_overspend:
                    amts = (1500, 1000)
                    expected_unique_debit[cid] = 5000
                else:
                    amts = (1000, 500)
                    expected_unique_debit[cid] = 3000

                l_a, l_b = leases[0], leases[1]
                ev_a1 = _offline_redeem_ev(store_id=l_a["store_id"], terminal_id="T1", card_id=cid, lease_id=l_a["lease_id"], amount_minor=amts[0], occurred_at=t0 + timedelta(minutes=1), lease_seq=1)
                ev_a2 = _offline_redeem_ev(store_id=l_a["store_id"], terminal_id="T1", card_id=cid, lease_id=l_a["lease_id"], amount_minor=amts[1], occurred_at=t0 + timedelta(minutes=2), lease_seq=2)
                ev_b1 = _offline_redeem_ev(store_id=l_b["store_id"], terminal_id="T1", card_id=cid, lease_id=l_b["lease_id"], amount_minor=amts[0], occurred_at=t0 + timedelta(minutes=3), lease_seq=1)
                ev_b2 = _offline_redeem_ev(store_id=l_b["store_id"], terminal_id="T1", card_id=cid, lease_id=l_b["lease_id"], amount_minor=amts[1], occurred_at=t0 + timedelta(minutes=4), lease_seq=2)
                expected_accepted_count[cid] = 4
                dup_events_by_card[cid] = [ev_a1, ev_b2]

                # Concurrent terminal batch uploads across both replicas (with duplicate in batch 2)
                b1_evs = [ev_a1, ev_a2]
                b2_evs = [ev_b1, ev_b2, ev_a1]  # includes duplicate ev_a1
                if is_full_overspend:
                    b2_evs.append(
                        _offline_redeem_ev(store_id=l_b["store_id"], terminal_id="T1", card_id=cid, lease_id=l_b["lease_id"], amount_minor=1, occurred_at=t0 + timedelta(minutes=5), lease_seq=3)
                    )

                bar = threading.Barrier(2, timeout=10)

                def send_batch(client: TestClient, evs: list[dict]) -> dict:
                    bar.wait()
                    r = client.post("/api/v1/events/batch", json={"events": evs})
                    assert r.status_code == 200
                    return r.json()

                with ThreadPoolExecutor(max_workers=2) as pair:
                    f1 = pair.submit(send_batch, c1, b1_evs)
                    f2 = pair.submit(send_batch, c2, b2_evs)
                    r1, r2 = f1.result(timeout=15), f2.result(timeout=15)
                with resp_lock:
                    batch_responses.extend([r1, r2])

            with ThreadPoolExecutor(max_workers=8) as pool:
                for fut in [pool.submit(sync_card_concurrently, i) for i in range(num_cards)]:
                    fut.result(timeout=30)

            # Re-submit duplicates explicitly after concurrent phase -> all must be duplicates, 0 accepted
            dup_batch_all = [ev for cid in cards for ev in dup_events_by_card[cid]]
            dup_res = c2.post("/api/v1/events/batch", json={"events": dup_batch_all})
            assert dup_res.status_code == 200
            assert dup_res.json()["duplicates"] == len(dup_batch_all)
            assert dup_res.json()["accepted"] == 0

            # 4. Assert ALL 6 invariants directly against PostgreSQL across all 40 cards
            db_session.expire_all()
            card_rows = db_session.execute(
                select(GiftCard).where(GiftCard.generation_id == 1, GiftCard.card_id.in_(cards))
            ).scalars().all()
            assert len(card_rows) == num_cards

            total_flagged_events = sum(int(r["flagged"]) for r in batch_responses)
            # Some cards may have both terminals cross 0 concurrently if balance=0 ->Wait: 2500 max store cap means
            # first 2500 leaves 500 >= 0; only the second store's redemption takes balance below 0 -> >= 1 flagged per overspent card!
            assert total_flagged_events >= len(expected_overspent_cards)

            for card_row in card_rows:
                cid = card_row.card_id
                exp_bal = initial_balance - expected_unique_debit[cid]
                assert card_row.current_balance_minor == exp_bal
                assert card_row.current_balance_minor + card_row.max_exposure_minor >= 0
                assert card_row.overspend_minor <= max_exposure

                if cid in expected_overspent_cards:
                    assert card_row.current_balance_minor == -2000
                    assert card_row.status == "OVERSPENT"
                    assert card_row.overspend_minor == 2000
                else:
                    assert card_row.current_balance_minor == 0
                    assert card_row.status == "ACTIVE"
                    assert card_row.overspend_minor == 0

                # Audit trail checks: exactly-once offline debits & OVERSPENT flag on every overspent card
                audits = db_session.execute(
                    select(GiftCardAudit).where(
                        GiftCardAudit.generation_id == 1,
                        GiftCardAudit.card_id == cid,
                    )
                ).scalars().all()
                offline_debits = [a for a in audits if a.audit_type == "OFFLINE_REDEEM"]
                assert len(offline_debits) == expected_accepted_count[cid]
                assert sum(a.amount_minor for a in offline_debits) == expected_unique_debit[cid]

                overspent_audits = [a for a in audits if a.audit_type == "OVERSPENT"]
                if cid in expected_overspent_cards:
                    assert len(overspent_audits) >= 1
                else:
                    assert len(overspent_audits) == 0

            # Reserved <= balance + Emax AND per-store <= 2500 for every card after redemptions
            post_lease_rows = db_session.execute(
                select(GiftCardLease).where(
                    GiftCardLease.generation_id == 1,
                    GiftCardLease.card_id.in_(cards),
                )
            ).scalars().all()
            by_card_post: dict[str, list[GiftCardLease]] = {cid: [] for cid in cards}
            for l_row in post_lease_rows:
                by_card_post[l_row.card_id].append(l_row)
                assert l_row.status != "RELEASED"  # None released before reconciliation_deadline!

            for card_row in card_rows:
                cid = card_row.card_id
                rem_res = sum(l.remaining_allowance_minor for l in by_card_post[cid] if l.status != "RELEASED")
                assert rem_res <= card_row.current_balance_minor + max_exposure

            # 5. Scheduler deadline verification: NO allowance released at expires_at OR exact reconciliation_deadline
            shell = SchedulerShell(
                settings=Settings(
                    _env_file=None,
                    database_url=rt_url,
                    deployment_profile="test",
                    app_simulation_mode=True,
                    replica_id="sched-aptos40",
                    scheduler_lock_key=20261240,
                )
            )
            try:
                advance_simulation_clock_by(db_session, exp - (t0 + timedelta(minutes=10)))
                db_session.commit()
                assert shell.run_tick() is True

                advance_simulation_clock_by(db_session, deadline - exp)
                db_session.commit()
                assert shell.run_tick() is True

                # At exact reconciliation_deadline: ZERO leases for our 40 cards may be RELEASED
                db_session.expire_all()
                still_unreleased = db_session.execute(
                    select(GiftCardLease).where(
                        GiftCardLease.generation_id == 1,
                        GiftCardLease.card_id.in_(cards),
                    )
                ).scalars().all()
                assert all(l.status == "AWAITING_RECONCILIATION" for l in still_unreleased)
                for p_cid in partial_cards:
                    q_p = c1.get(f"/api/v1/giftcards/{p_cid}").json()
                    assert q_p["total_active_lease_allowance_minor"] == 2000
                    assert q_p["spendable_online_minor"] == 0

                # 1 second strictly AFTER reconciliation_deadline -> all remaining leases released cleanly
                advance_simulation_clock_by(db_session, timedelta(seconds=1))
                db_session.commit()
                assert shell.run_tick() is True

                db_session.expire_all()
                all_released = db_session.execute(
                    select(GiftCardLease).where(
                        GiftCardLease.generation_id == 1,
                        GiftCardLease.card_id.in_(cards),
                    )
                ).scalars().all()
                assert all(l.status == "RELEASED" and l.release_reason == "EXPIRED" for l in all_released)
            finally:
                shell.close()
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_same_terminal_consecutive_leases_independent_lease_seq(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Same terminal receives consecutive leases, each starting lease_seq independently at 1."""
    stores = _create_m3_stores(db_session, 1)
    t0 = datetime(2026, 12, 8, 16, 0, 0, tzinfo=timezone.utc)
    exp = t0 + timedelta(hours=6)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-consec",
        )
    )
    card_id = f"GC-CONSEC-{uuid.uuid4().hex[:8]}"
    l1_id = f"L1-{card_id}"
    l2_id = f"L2-{card_id}"

    try:
        with TestClient(app) as client:
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/load",
                    headers={"Idempotency-Key": "init-consec"},
                    json={"amount_minor": 4000, "max_exposure_minor": 1000, "max_store_allowance_minor": 3000},
                ).status_code
                == 201
            )

            # Lease 1 on (stores[0], T1)
            r_l1 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "issue-l1"},
                json={
                    "lease_id": l1_id,
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "allowance_minor": 2000,
                    "expires_at": exp.isoformat(),
                },
            )
            assert r_l1.status_code == 201

            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            # Lease 1 ingests lease_seq=1 (500) + conflicting duplicate lease_seq=1 (rejected)
            l1_ev1 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l1_id, amount_minor=500, occurred_at=t0 + timedelta(minutes=1), lease_seq=1)
            l1_ev1_dup = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l1_id, amount_minor=100, occurred_at=t0 + timedelta(minutes=1), lease_seq=1)
            b1 = client.post("/api/v1/events/batch", json={"events": [l1_ev1, l1_ev1_dup]}).json()
            assert b1["accepted"] == 1
            assert b1["rejected"] == 1
            assert b1["items"][1]["reason"] == "DUPLICATE_LEASE_SEQ"

            # Premature finalization at final_seq=2 before lease_seq=2 arrives must fail cleanly
            gap1 = client.post(
                f"/api/v1/giftcards/{card_id}/leases/{l1_id}/release",
                headers={"Idempotency-Key": "rel-l1-gap"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 2,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert gap1.status_code == 409
            assert gap1.json()["error"] == "INCOMPLETE_OFFLINE_SEQUENCE"

            # Ingest lease_seq=2 (300), then finalize Lease 1 at final_seq=2
            l1_ev2 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l1_id, amount_minor=300, occurred_at=t0 + timedelta(minutes=2), lease_seq=2)
            assert client.post("/api/v1/events/batch", json={"events": [l1_ev2]}).json()["accepted"] == 1

            rel1 = client.post(
                f"/api/v1/giftcards/{card_id}/leases/{l1_id}/release",
                headers={"Idempotency-Key": "rel-l1-ok"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 2,
                    "finalized_at": (t0 + timedelta(minutes=10)).isoformat(),
                },
            )
            assert rel1.status_code == 200
            assert rel1.json()["status"] == "RELEASED"
            assert rel1.json()["finalized_seq"] == 2

            # Now issue consecutive Lease 2 on the EXACT SAME card, store, and terminal T1
            r_l2 = client.post(
                f"/api/v1/giftcards/{card_id}/leases",
                headers={"Idempotency-Key": "issue-l2"},
                json={
                    "lease_id": l2_id,
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "allowance_minor": 1500,
                    "expires_at": (exp + timedelta(hours=2)).isoformat(),
                },
            )
            assert r_l2.status_code == 201

            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            # Second lease independently starts at lease_seq=1; submit lease_seq=2 first to prove gap protection
            l2_ev2 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l2_id, amount_minor=400, occurred_at=t0 + timedelta(minutes=12), lease_seq=2)
            l2_ev2_dup = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l2_id, amount_minor=100, occurred_at=t0 + timedelta(minutes=12), lease_seq=2)
            b2 = client.post("/api/v1/events/batch", json={"events": [l2_ev2, l2_ev2_dup]}).json()
            assert b2["accepted"] == 1
            assert b2["rejected"] == 1
            assert b2["items"][1]["reason"] == "DUPLICATE_LEASE_SEQ"

            gap2 = client.post(
                f"/api/v1/giftcards/{card_id}/leases/{l2_id}/release",
                headers={"Idempotency-Key": "rel-l2-gap"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 2,
                    "finalized_at": (t0 + timedelta(minutes=20)).isoformat(),
                },
            )
            assert gap2.status_code == 409
            assert gap2.json()["error"] == "INCOMPLETE_OFFLINE_SEQUENCE"

            # Second lease starts independently at lease_seq=1; once seq=1 arrives, Lease 2 finalizes cleanly
            l2_ev1 = _offline_redeem_ev(store_id=stores[0], terminal_id="T1", card_id=card_id, lease_id=l2_id, amount_minor=250, occurred_at=t0 + timedelta(minutes=11), lease_seq=1)
            assert client.post("/api/v1/events/batch", json={"events": [l2_ev1]}).json()["accepted"] == 1

            rel2 = client.post(
                f"/api/v1/giftcards/{card_id}/leases/{l2_id}/release",
                headers={"Idempotency-Key": "rel-l2-ok"},
                json={
                    "store_id": stores[0],
                    "terminal_id": "T1",
                    "terminal_finalized": True,
                    "final_seq": 2,
                    "finalized_at": (t0 + timedelta(minutes=20)).isoformat(),
                },
            )
            assert rel2.status_code == 200
            assert rel2.json()["status"] == "RELEASED"
            assert rel2.json()["finalized_seq"] == 2

            # Verify final card totals (4000 - (500 + 300) - (400 + 250) = 2550) & sequence rows per lease
            q = client.get(f"/api/v1/giftcards/{card_id}").json()
            assert q["current_balance_minor"] == 2550
            assert q["total_active_lease_allowance_minor"] == 0
            assert q["spendable_online_minor"] == 2550
            assert [l["finalized_seq"] for l in q["terminal_leases"]] == [2, 2]

            seqs_l1 = db_session.execute(
                select(GiftCardLeaseSequence.lease_seq)
                .where(GiftCardLeaseSequence.generation_id == 1, GiftCardLeaseSequence.lease_id == l1_id)
                .order_by(GiftCardLeaseSequence.lease_seq)
            ).scalars().all()
            seqs_l2 = db_session.execute(
                select(GiftCardLeaseSequence.lease_seq)
                .where(GiftCardLeaseSequence.generation_id == 1, GiftCardLeaseSequence.lease_id == l2_id)
                .order_by(GiftCardLeaseSequence.lease_seq)
            ).scalars().all()
            assert seqs_l1 == [1, 2]
            assert seqs_l2 == [1, 2]
    finally:
        app.state.engine.dispose()
