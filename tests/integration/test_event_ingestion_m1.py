"""PostgreSQL integration and two-replica concurrency tests for M1.4/M1.5."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select, text
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.models import EventBatch, EventLog, EventOutcome, Store, StoreStream
from app.main import create_app
from app.schemas.events import BatchEventIn
from app.services.event_ingestion import ingest_batch
from harness.clock_control import initialize_simulation_clock


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


def _make_sale_dict(
    *,
    event_id: uuid.UUID | None = None,
    store_id: str = "STORE-UTC",
    terminal_id: str = "TERM-1",
    occurred_at: datetime | None = None,
    sale_id: str | None = None,
    amount_minor: int = 1500,
) -> dict:
    eid = event_id or uuid.uuid4()
    ts = (occurred_at or datetime.now(timezone.utc)).isoformat()
    return {
        "event_id": str(eid),
        "event_type": "sale",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": ts,
        "payload": {
            "sale_id": sale_id or f"SALE-{eid}",
            "amount_minor": amount_minor,
        },
    }


def test_batch_ingest_happy_path_lookup_and_store_seq(
    test_db_url: str,
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    rt_settings = Settings(
        _env_file=None,
        database_url=_runtime_db_url(test_db_url),
        replica_id="api1-int",
    )
    app = create_app(settings=rt_settings)
    base_seq = (
        db_session.execute(
            select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-UTC")
        ).scalar_one_or_none()
        or 0
    )

    e1 = uuid.uuid4()
    e2 = uuid.uuid4()
    req = {
        "events": [
            _make_sale_dict(event_id=e1, store_id="STORE-UTC", amount_minor=1000),
            _make_sale_dict(event_id=e2, store_id="STORE-UTC", amount_minor=2500),
        ]
    }

    with TestClient(app) as client:
        resp = client.post("/api/v1/events/batch", json=req)
        assert resp.status_code == 200
        data = resp.json()
        assert data["accepted"] == 2
        assert data["duplicates"] == 0
        assert data["pending"] == 0
        assert data["rejected"] == 0
        assert len(data["items"]) == 2
        assert all(item["status"] == "ACCEPTED" for item in data["items"])

        # Lookup endpoint
        r1 = client.get(f"/api/v1/events/{e1}")
        assert r1.status_code == 200
        r1_json = r1.json()
        assert r1_json["event_id"] == str(e1)
        assert r1_json["store_seq"] == base_seq + 1
        assert r1_json["status"] == "ACCEPTED"

        r2 = client.get(f"/api/v1/events/{e2}")
        assert r2.status_code == 200
        assert r2.json()["store_seq"] == base_seq + 2

        missing = client.get(f"/api/v1/events/{uuid.uuid4()}")
        assert missing.status_code == 404
        assert missing.json()["error"] == "EVENT_NOT_FOUND"


def test_in_batch_and_db_duplicates_and_event_id_reuse_409_rollback(
    test_db_url: str,
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    rt_settings = Settings(
        _env_file=None,
        database_url=_runtime_db_url(test_db_url),
        replica_id="api1-dup",
    )
    app = create_app(settings=rt_settings)

    e1 = uuid.uuid4()
    e2 = uuid.uuid4()
    ts = datetime.now(timezone.utc)
    sale1 = _make_sale_dict(event_id=e1, store_id="STORE-NYC", occurred_at=ts, sale_id="S-DUP-1", amount_minor=500)
    # Identical canonical payload with reversed payload key order and +05:30 offset for same instant
    sale1_reformatted = {
        "event_id": str(e1),
        "event_type": "sale",
        "store_id": "STORE-NYC",
        "terminal_id": "TERM-1",
        "occurred_at": (ts.astimezone(timezone(timedelta(hours=5, minutes=30)))).isoformat(),
        "payload": {"amount_minor": 500, "sale_id": "S-DUP-1"},
    }
    sale2 = _make_sale_dict(event_id=e2, store_id="STORE-NYC", occurred_at=ts, sale_id="S-DUP-2", amount_minor=700)

    before_seq = (
        db_session.execute(
            select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-NYC")
        ).scalar_one_or_none()
        or 0
    )

    with TestClient(app) as client:
        # 1. Conflicting payload within one batch -> 409 before any write
        conflict_batch = {
            "events": [
                sale2,
                sale1,
                _make_sale_dict(event_id=e1, store_id="STORE-NYC", occurred_at=ts, sale_id="S-DUP-1", amount_minor=999),
            ]
        }
        r_conflict_local = client.post("/api/v1/events/batch", json=conflict_batch)
        assert r_conflict_local.status_code == 409
        assert r_conflict_local.json()["error"] == "EVENT_ID_REUSE"
        assert db_session.execute(select(EventLog).where(EventLog.event_id == e2)).scalar_one_or_none() is None

        # 2. Valid batch with identical in-batch duplicate -> 1+1 accepted, 1 duplicate
        r_ok = client.post("/api/v1/events/batch", json={"events": [sale1, sale2, sale1_reformatted]})
        assert r_ok.status_code == 200
        body = r_ok.json()
        assert body["accepted"] == 2
        assert body["duplicates"] == 1
        assert [item["status"] for item in body["items"]] == ["ACCEPTED", "ACCEPTED", "ACCEPTED"]

        db_session.expire_all()
        mid_seq = db_session.execute(
            select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-NYC")
        ).scalar_one()
        assert mid_seq == before_seq + 2

        # 3. DB duplicate retry -> 0 accepted, 2 duplicates, sequence unchanged
        r_retry = client.post("/api/v1/events/batch", json={"events": [sale1_reformatted, sale2]})
        assert r_retry.status_code == 200
        assert r_retry.json()["accepted"] == 0
        assert r_retry.json()["duplicates"] == 2

        # 4. DB EVENT_ID_REUSE alongside a brand-new event -> 409 and whole batch rolls back
        e3 = uuid.uuid4()
        sale3 = _make_sale_dict(event_id=e3, store_id="STORE-NYC", occurred_at=ts, sale_id="S-NEW-3", amount_minor=300)
        sale1_tampered = _make_sale_dict(event_id=e1, store_id="STORE-NYC", occurred_at=ts, sale_id="S-DUP-1", amount_minor=501)
        r_conflict_db = client.post("/api/v1/events/batch", json={"events": [sale3, sale1_tampered]})
        assert r_conflict_db.status_code == 409
        assert r_conflict_db.json()["error"] == "EVENT_ID_REUSE"

        db_session.expire_all()
        assert db_session.execute(select(EventLog).where(EventLog.event_id == e3)).scalar_one_or_none() is None
        after_seq = db_session.execute(
            select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-NYC")
        ).scalar_one()
        assert after_seq == mid_seq


def test_48h_late_window_and_future_skew_persisted_as_rejected_outcomes(
    test_db_url: str,
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    sim_now = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, sim_now)
    db_session.commit()

    try:
        sim_settings = Settings(
            _env_file=None,
            database_url=_runtime_db_url(test_db_url),
            deployment_profile="test",
            app_simulation_mode=True,
            future_clock_skew_tolerance_seconds=60,
            replica_id="api1-sim",
        )
        app = create_app(settings=sim_settings)

        e_exact_48h = uuid.uuid4()
        e_beyond_48h = uuid.uuid4()
        e_future = uuid.uuid4()

        payload = {
            "events": [
                _make_sale_dict(
                    event_id=e_exact_48h,
                    store_id="STORE-BLR",
                    occurred_at=sim_now - timedelta(hours=48),
                ),
                _make_sale_dict(
                    event_id=e_beyond_48h,
                    store_id="STORE-BLR",
                    occurred_at=sim_now - timedelta(hours=48, seconds=1),
                ),
                _make_sale_dict(
                    event_id=e_future,
                    store_id="STORE-BLR",
                    occurred_at=sim_now + timedelta(seconds=61),
                ),
            ]
        }

        with TestClient(app) as client:
            resp = client.post("/api/v1/events/batch", json=payload)
            assert resp.status_code == 200
            body = resp.json()
            assert body["accepted"] == 1
            assert body["rejected"] == 2
            assert body["items"][0] == {"event_id": str(e_exact_48h), "status": "ACCEPTED", "reason": None}
            assert body["items"][1] == {
                "event_id": str(e_beyond_48h),
                "status": "REJECTED",
                "reason": "LATE_BEYOND_SUPPORTED_WINDOW",
            }
            assert body["items"][2] == {
                "event_id": str(e_future),
                "status": "REJECTED",
                "reason": "FUTURE_OCCURRED_AT",
            }

            # All 3 schema-valid events are durably persisted in immutable journal + outcomes
            assert client.get(f"/api/v1/events/{e_beyond_48h}").json()["reason_code"] == "LATE_BEYOND_SUPPORTED_WINDOW"
    finally:
        db_session.rollback()
        db_session.execute(
            text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
        )
        db_session.commit()


def test_mid_batch_db_failure_rolls_back_journal_outcomes_batches_and_store_seq(
    test_db_url: str,
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    rt_settings = Settings(
        _env_file=None,
        database_url=_runtime_db_url(test_db_url),
        replica_id="api-rollback",
    )
    app = create_app(settings=rt_settings)
    session_factory = app.state.session_factory

    before_seq = (
        db_session.execute(
            select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-UTC")
        ).scalar_one_or_none()
        or 0
    )

    e1 = uuid.uuid4()
    e2 = uuid.uuid4()
    events = [
        BatchEventIn.model_validate(_make_sale_dict(event_id=e1, store_id="STORE-UTC")),
        BatchEventIn.model_validate(_make_sale_dict(event_id=e2, store_id="STORE-UTC")),
    ]

    def inject_mid_batch_failure(sess: Session) -> None:
        # Confirm rows were flushed inside the open tx before failure
        assert sess.execute(select(EventLog).where(EventLog.event_id == e1)).scalar_one_or_none() is not None
        assert sess.execute(select(EventOutcome).where(EventOutcome.event_id == e2)).scalar_one_or_none() is not None
        raise RuntimeError("Injected mid-batch failure")

    try:
        with pytest.raises(RuntimeError, match="Injected mid-batch failure"):
            ingest_batch(
                session_factory,
                events,
                settings=rt_settings,
                on_after_journal_hook=inject_mid_batch_failure,
            )

        db_session.expire_all()
        assert db_session.execute(select(EventLog).where(EventLog.event_id.in_([e1, e2]))).scalars().all() == []
        assert db_session.execute(select(EventOutcome).where(EventOutcome.event_id.in_([e1, e2]))).scalars().all() == []
        after_seq = (
            db_session.execute(
                select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-UTC")
            ).scalar_one_or_none()
            or 0
        )
        assert after_seq == before_seq
        assert db_session.execute(select(EventBatch).where(EventBatch.replica_id == "api-rollback")).scalars().all() == []
    finally:
        app.state.engine.dispose()


def test_two_replica_concurrent_duplicate_and_conflict_and_store_seq(
    test_db_url: str,
    db_session: Session,
    seeded_stores: list[Store],
) -> None:
    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(settings=Settings(_env_file=None, database_url=rt_url, replica_id="api1"))
    app2 = create_app(settings=Settings(_env_file=None, database_url=rt_url, replica_id="api2"))

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # 1. Simultaneous identical event across both replicas -> 1 accepted, 1 duplicate
            shared_eid = uuid.uuid4()
            same_payload = {"events": [_make_sale_dict(event_id=shared_eid, store_id="STORE-UTC", amount_minor=1200)]}
            barrier1 = threading.Barrier(2, timeout=5)

            def post_same(client: TestClient) -> dict:
                barrier1.wait()
                r = client.post("/api/v1/events/batch", json=same_payload)
                assert r.status_code == 200
                return r.json()

            with ThreadPoolExecutor(max_workers=2) as pool:
                r_a, r_b = [f.result(timeout=10) for f in (pool.submit(post_same, c1), pool.submit(post_same, c2))]

            assert r_a["accepted"] + r_b["accepted"] == 1
            assert r_a["duplicates"] + r_b["duplicates"] == 1

            # 2. Simultaneous same event_id with different payload -> one 200, one 409
            race_eid = uuid.uuid4()
            ts = datetime.now(timezone.utc)
            p1 = {"events": [_make_sale_dict(event_id=race_eid, store_id="STORE-UTC", occurred_at=ts, sale_id="S-RACE", amount_minor=100)]}
            p2 = {"events": [_make_sale_dict(event_id=race_eid, store_id="STORE-UTC", occurred_at=ts, sale_id="S-RACE", amount_minor=999)]}
            barrier2 = threading.Barrier(2, timeout=5)

            def post_race(client: TestClient, body: dict) -> int:
                barrier2.wait()
                return client.post("/api/v1/events/batch", json=body).status_code

            with ThreadPoolExecutor(max_workers=2) as pool:
                codes = sorted(
                    f.result(timeout=10)
                    for f in (pool.submit(post_race, c1, p1), pool.submit(post_race, c2, p2))
                )
            assert codes == [200, 409]

            # 3. Concurrent disjoint batches on STORE-BLR -> strictly contiguous store_seq
            start_seq = (
                db_session.execute(
                    select(StoreStream.last_store_seq).where(StoreStream.store_id == "STORE-BLR")
                ).scalar_one_or_none()
                or 0
            )
            eids_batch_a = [uuid.uuid4() for _ in range(5)]
            eids_batch_b = [uuid.uuid4() for _ in range(5)]
            barrier3 = threading.Barrier(2, timeout=5)

            def post_disjoint(client: TestClient, eids: list[uuid.UUID]) -> dict:
                barrier3.wait()
                body = {"events": [_make_sale_dict(event_id=eid, store_id="STORE-BLR") for eid in eids]}
                r = client.post("/api/v1/events/batch", json=body)
                assert r.status_code == 200
                return r.json()

            with ThreadPoolExecutor(max_workers=2) as pool:
                res_a, res_b = [
                    f.result(timeout=10)
                    for f in (
                        pool.submit(post_disjoint, c1, eids_batch_a),
                        pool.submit(post_disjoint, c2, eids_batch_b),
                    )
                ]
            assert res_a["accepted"] == 5 and res_b["accepted"] == 5

            db_session.expire_all()
            seqs = sorted(
                db_session.execute(
                    select(EventLog.store_seq).where(
                        EventLog.event_id.in_(eids_batch_a + eids_batch_b)
                    )
                ).scalars().all()
            )
            assert seqs == list(range(start_seq + 1, start_seq + 11))
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()
