"""PostgreSQL integration and concurrency tests for M2: sales, returns, voids, business date, day close, and adjustments."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import Settings
from app.db.models import (
    EventLog,
    EventOutcome,
    ProjectionGeneration,
    Sale,
    Store,
    StoreDayEntry,
    StoreDayTotal,
)
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from app.projections.live_writer import apply_sale_return_void_event, seal_store_day_projection
from app.schemas.common import EventType
from harness.clock_control import advance_simulation_clock_by, initialize_simulation_clock


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


def _create_isolated_stores(db_session: Session, suffix: str) -> dict[str, str]:
    stores = {
        "UTC": f"M2-UTC-{suffix}",
        "NYC": f"M2-NYC-{suffix}",
        "BLR": f"M2-BLR-{suffix}",
    }
    rows = [
        {"store_id": stores["UTC"], "timezone": "UTC", "cutoff_minute": 120, "enabled": True},
        {"store_id": stores["NYC"], "timezone": "America/New_York", "cutoff_minute": 120, "enabled": True},
        {"store_id": stores["BLR"], "timezone": "Asia/Kolkata", "cutoff_minute": 120, "enabled": True},
    ]
    db_session.execute(
        pg_insert(Store).values(rows).on_conflict_do_nothing(index_elements=["store_id"])
    )
    db_session.commit()
    return stores


@pytest.fixture()
def sim_clock_guard(db_session: Session):
    """Ensure simulation_clock is reset to disabled after tests that advance it."""
    yield
    db_session.rollback()
    db_session.execute(
        text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
    )
    db_session.commit()


def _sale_ev(store_id: str, sale_id: str, amount_minor: int, occurred_at: datetime, terminal: str = "T1") -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "sale",
        "store_id": store_id,
        "terminal_id": terminal,
        "occurred_at": occurred_at.isoformat(),
        "payload": {"sale_id": sale_id, "amount_minor": amount_minor},
    }


def _return_ev(
    store_id: str,
    return_id: str,
    sale_id: str,
    amount_minor: int,
    occurred_at: datetime,
    terminal: str = "T1",
) -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "return",
        "store_id": store_id,
        "terminal_id": terminal,
        "occurred_at": occurred_at.isoformat(),
        "payload": {
            "return_id": return_id,
            "original_sale_id": sale_id,
            "amount_minor": amount_minor,
        },
    }


def _void_ev(store_id: str, void_id: str, sale_id: str, occurred_at: datetime, terminal: str = "T1") -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "void",
        "store_id": store_id,
        "terminal_id": terminal,
        "occurred_at": occurred_at.isoformat(),
        "payload": {"void_id": void_id, "target_sale_id": sale_id},
    }


def test_all_sale_return_void_permutations_and_cross_store_returns(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_isolated_stores(db_session, uuid.uuid4().hex[:6])
    s_utc, s_nyc = stores["UTC"], stores["NYC"]
    t_anchor = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t_anchor)
    db_session.commit()

    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=_runtime_db_url(test_db_url),
            deployment_profile="test",
            app_simulation_mode=True,
            replica_id="api1-perm",
        )
    )

    with TestClient(app) as client:
        # 1. sale -> return
        e_s1 = _sale_ev(s_utc, "S1", 1000, t_anchor - timedelta(hours=1))
        e_r1 = _return_ev(s_utc, "R1", "S1", 400, t_anchor - timedelta(minutes=30))
        r = client.post("/api/v1/events/batch", json={"events": [e_s1, e_r1]})
        assert r.status_code == 200 and r.json()["accepted"] == 2

        # 2. return -> sale (cross-store return parked then resolved onto NYC)
        e_r2 = _return_ev(s_nyc, "R2", "S2", 300, t_anchor - timedelta(minutes=20))
        r_park = client.post("/api/v1/events/batch", json={"events": [e_r2]})
        assert r_park.json()["pending"] == 1
        e_s2 = _sale_ev(s_utc, "S2", 1000, t_anchor - timedelta(minutes=10))
        r_resolve = client.post("/api/v1/events/batch", json={"events": [e_s2]})
        assert r_resolve.json()["accepted"] == 1
        assert client.get(f"/api/v1/events/{e_r2['event_id']}").json()["status"] == "ACCEPTED"

        # 3. sale -> void
        e_s3 = _sale_ev(s_utc, "S3", 800, t_anchor - timedelta(minutes=10))
        e_v3 = _void_ev(s_utc, "V3", "S3", t_anchor - timedelta(minutes=5))
        assert client.post("/api/v1/events/batch", json={"events": [e_s3, e_v3]}).json()["accepted"] == 2

        # 4. void -> sale
        e_v4 = _void_ev(s_utc, "V4", "S4", t_anchor - timedelta(minutes=15))
        assert client.post("/api/v1/events/batch", json={"events": [e_v4]}).json()["pending"] == 1
        e_s4 = _sale_ev(s_utc, "S4", 900, t_anchor - timedelta(minutes=10))
        assert client.post("/api/v1/events/batch", json={"events": [e_s4]}).json()["accepted"] == 1
        assert client.get(f"/api/v1/events/{e_v4['event_id']}").json()["status"] == "ACCEPTED"

        # 5. return -> void -> sale (pending void precedence)
        e_r5 = _return_ev(s_utc, "R5", "S5", 200, t_anchor - timedelta(minutes=20))
        e_v5 = _void_ev(s_utc, "V5", "S5", t_anchor - timedelta(minutes=15))
        assert client.post("/api/v1/events/batch", json={"events": [e_r5, e_v5]}).json()["pending"] == 2
        e_s5 = _sale_ev(s_utc, "S5", 500, t_anchor - timedelta(minutes=5))
        assert client.post("/api/v1/events/batch", json={"events": [e_s5]}).json()["accepted"] == 1
        assert client.get(f"/api/v1/events/{e_v5['event_id']}").json()["status"] == "ACCEPTED"
        r5_out = client.get(f"/api/v1/events/{e_r5['event_id']}").json()
        assert r5_out["status"] == "REJECTED"
        assert r5_out["reason_code"] == "CONFLICT_SALE_VOIDED"

        # 6. void -> return -> sale (pending void precedence)
        e_v6 = _void_ev(s_utc, "V6", "S6", t_anchor - timedelta(minutes=20))
        e_r6 = _return_ev(s_utc, "R6", "S6", 200, t_anchor - timedelta(minutes=15))
        assert client.post("/api/v1/events/batch", json={"events": [e_v6, e_r6]}).json()["pending"] == 2
        e_s6 = _sale_ev(s_utc, "S6", 600, t_anchor - timedelta(minutes=5))
        client.post("/api/v1/events/batch", json={"events": [e_s6]})
        assert client.get(f"/api/v1/events/{e_v6['event_id']}").json()["status"] == "ACCEPTED"
        assert client.get(f"/api/v1/events/{e_r6['event_id']}").json()["reason_code"] == "CONFLICT_SALE_VOIDED"

        # 7 & 8 & 9. Partial returns, exact sum, and over-return rejection + smaller fit
        e_s7 = _sale_ev(s_utc, "S7", 1000, t_anchor - timedelta(minutes=5))
        e_r7a = _return_ev(s_utc, "R7A", "S7", 600, t_anchor - timedelta(minutes=4))
        e_r7_big = _return_ev(s_utc, "R7BIG", "S7", 500, t_anchor - timedelta(minutes=3))
        e_r7b = _return_ev(s_utc, "R7B", "S7", 400, t_anchor - timedelta(minutes=2))
        res7 = client.post("/api/v1/events/batch", json={"events": [e_s7, e_r7a, e_r7_big, e_r7b]}).json()
        assert res7["accepted"] == 3
        assert res7["rejected"] == 1
        assert res7["items"][2]["reason"] == "RETURN_EXCEEDS_SALE_AMOUNT"

        # 10. sale -> accepted return -> void (rejected)
        e_v1 = _void_ev(s_utc, "V1-LATE", "S1", t_anchor)
        r_v1 = client.post("/api/v1/events/batch", json={"events": [e_v1]}).json()
        assert r_v1["rejected"] == 1
        assert r_v1["items"][0]["reason"] == "CONFLICT_RETURNS_ALREADY_ACCEPTED"

        # 11. sale -> void -> return (rejected)
        e_r3 = _return_ev(s_utc, "R3-AFTER-VOID", "S3", 100, t_anchor)
        r_r3 = client.post("/api/v1/events/batch", json={"events": [e_r3]}).json()
        assert r_r3["rejected"] == 1
        assert r_r3["items"][0]["reason"] == "CONFLICT_SALE_VOIDED"

        # 12. Duplicate natural return_id, void_id, sale_id under different event_ids
        dup_ret = _return_ev(s_utc, "R1", "S1", 100, t_anchor)
        dup_void = _void_ev(s_utc, "V3", "S7", t_anchor)
        dup_sale = _sale_ev(s_utc, "S1", 500, t_anchor)
        wrong_store_void = _void_ev(s_nyc, "V-WRONG-STORE", "S7", t_anchor)
        r_dups = client.post(
            "/api/v1/events/batch",
            json={"events": [dup_ret, dup_void, dup_sale, wrong_store_void]},
        ).json()
        assert r_dups["rejected"] == 4
        assert [i["reason"] for i in r_dups["items"]] == [
            "DUPLICATE_RETURN_ID",
            "DUPLICATE_VOID_ID",
            "DUPLICATE_SALE_ID",
            "VOID_STORE_MISMATCH",
        ]

        # Verify totals:
        # s_utc sales: S1(1000) + S2(1000) + S3(800) + S4(900) + S5(500) + S6(600) + S7(1000) = 5800
        # s_utc returns: R1(400) + R7A(600) + R7B(400) = 1400 (R2 belongs to s_nyc!)
        # s_utc voids: V3(800) + V4(900) + V5(500) + V6(600) = 2800
        # s_utc net = 5800 - 1400 - 2800 = 1600
        t_utc = client.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-08").json()
        assert t_utc["gross_sales_minor"] == 5800
        assert t_utc["returns_minor"] == 1400
        assert t_utc["voids_minor"] == 2800
        assert t_utc["adjustments_minor"] == 0
        assert t_utc["net_total_minor"] == 1600

        # s_nyc received cross-store return R2(300)
        t_nyc = client.get(f"/api/v1/stores/{s_nyc}/totals?business_date=2026-12-08").json()
        assert t_nyc["gross_sales_minor"] == 0
        assert t_nyc["returns_minor"] == 300
        assert t_nyc["net_total_minor"] == -300


def test_day_close_late_adjustments_scheduler_catchup_and_rebuild_parity(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_isolated_stores(db_session, uuid.uuid4().hex[:6])
    s_utc, s_blr = stores["UTC"], stores["BLR"]

    # Anchor on 2026-12-08 12:00 UTC (BLR is 17:30 IST, both on business_date 2026-12-08)
    t_day1 = datetime(2026, 12, 8, 12, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t_day1)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    prod_app = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="production", app_simulation_mode=False)
    )
    sim_app = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-sim")
    )

    try:
        # Production mode rejects early close before 02:00 D+1 cutoff
        with TestClient(prod_app) as prod_client:
            early = prod_client.post(f"/api/v1/stores/{s_utc}/day-close", json={"business_date": "2026-12-08"})
            assert early.status_code == 409
            assert early.json()["error"] == "DAY_CLOSE_TOO_EARLY"

        with TestClient(sim_app) as client:
            # Sale S-D1(2000) and parked return R-D1-PENDING(500) on 2026-12-08
            e_s_d1 = _sale_ev(s_utc, "S-D1", 2000, t_day1 - timedelta(hours=2))
            e_s_void_d1 = _sale_ev(s_utc, "S-VOID-D1", 700, t_day1 - timedelta(hours=1))
            e_r_pend = _return_ev(s_utc, "R-PEND-D1", "S-FOR-LATER", 500, t_day1 - timedelta(minutes=30))
            # Also a BLR sale just before 02:00 IST on 2026-12-09 (20:29 UTC on Dec 8 -> business_date 2026-12-08)
            e_blr_before_cutoff = _sale_ev(
                s_blr, "S-BLR-1", 1200, datetime(2026, 12, 8, 11, 0, 0, tzinfo=timezone.utc)
            )
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [e_s_d1, e_s_void_d1, e_r_pend, e_blr_before_cutoff]},
                ).status_code
                == 200
            )

            # Advance simulation clock to 2026-12-09 02:00 UTC (exact close instant for UTC 2026-12-08!)
            # Note: at 02:00 UTC (07:30 IST), BLR 2026-12-08 (closed at 20:30 UTC Dec 8) is ALSO due!
            t_day2 = datetime(2026, 12, 9, 2, 0, 0, tzinfo=timezone.utc)
            advance_simulation_clock_by(db_session, t_day2 - t_day1)
            db_session.commit()

            # Scheduler runs due closes without sleeping (distinct lock key from live Compose scheduler)
            shell = SchedulerShell(
                settings=Settings(
                    _env_file=None,
                    database_url=rt_url,
                    deployment_profile="test",
                    app_simulation_mode=True,
                    replica_id="scheduler-m2",
                    scheduler_lock_key=20261299,
                )
            )
            try:
                assert shell.run_tick() is True
            finally:
                shell.close()

            # Verify repeated manual close on 2026-12-08 is idempotent
            c1 = client.post(f"/api/v1/stores/{s_utc}/day-close", json={"business_date": "2026-12-08"})
            c2 = client.post(f"/api/v1/stores/{s_utc}/day-close", json={"business_date": "2026-12-08"})
            assert c1.status_code == 200 and c2.status_code == 200
            assert c1.json()["already_closed"] is True
            assert c1.json()["close_event_id"] == c2.json()["close_event_id"]

            closed_snap_d1 = client.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-08").json()
            assert closed_snap_d1["is_closed"] is True
            assert closed_snap_d1["gross_sales_minor"] == 2700
            assert closed_snap_d1["net_total_minor"] == 2700

            # In simulation mode, also close 2026-12-09 to test multi-consecutive closed days -> posts to 2026-12-10
            c_d2 = client.post(f"/api/v1/stores/{s_utc}/day-close", json={"business_date": "2026-12-09"})
            assert c_d2.status_code == 200 and c_d2.json()["is_closed"] is True

            # Now send late sale (+1000), late return (-300), late void (-700) for economic_business_date 2026-12-08,
            # AND send S-FOR-LATER (1500, economic date 2026-12-09) which resolves R-PEND-D1 (economic date 2026-12-08)!
            late_sale = _sale_ev(s_utc, "S-LATE-D1", 1000, t_day1 - timedelta(hours=3))
            late_ret = _return_ev(s_utc, "R-LATE-D1", "S-D1", 300, t_day1 - timedelta(hours=2))
            late_void = _void_ev(s_utc, "V-LATE-D1", "S-VOID-D1", t_day1 - timedelta(hours=1))
            sale_for_later = _sale_ev(s_utc, "S-FOR-LATER", 1500, t_day2)

            r_late = client.post(
                "/api/v1/events/batch",
                json={"events": [late_sale, late_ret, late_void, sale_for_later]},
            )
            assert r_late.status_code == 200
            assert r_late.json()["accepted"] == 4

            # Closed day 2026-12-08 MUST be completely immutable
            after_d1 = client.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-08").json()
            assert after_d1 == closed_snap_d1

            # Closed day 2026-12-09 MUST also be immutable (0)
            after_d2 = client.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-09").json()
            assert after_d2["is_closed"] is True
            assert after_d2["net_total_minor"] == 0

            # Earliest later open day 2026-12-10 receives all linked adjustments:
            # +1000 (late_sale) - 300 (late_ret) - 700 (late_void) + 1500 (sale_for_later) - 500 (R-PEND-D1) = +1000
            d3 = client.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-10").json()
            assert d3["is_closed"] is False
            assert d3["gross_sales_minor"] == 0
            assert d3["adjustments_minor"] == 1000
            assert d3["net_total_minor"] == 1000
            assert len(d3["adjustments"]) == 5
            assert all(adj["posting_business_date"] == "2026-12-10" for adj in d3["adjustments"])

            # Verify event_log persisted timezone, cutoff, and economic_business_date snapshot
            db_session.expire_all()
            ev_row = db_session.execute(
                select(EventLog).where(EventLog.event_id == uuid.UUID(e_blr_before_cutoff["event_id"]))
            ).scalar_one()
            assert ev_row.store_timezone == "Asia/Kolkata"
            assert ev_row.store_cutoff_minute == 120
            assert ev_row.economic_business_date == date(2026, 12, 8)
    finally:
        prod_app.state.engine.dispose()
        sim_app.state.engine.dispose()

    # Rebuild compatibility check: replay event_log for our isolated stores into generation 2
    gen2 = ProjectionGeneration(status="BUILDING")
    db_session.add(gen2)
    db_session.flush()

    replay_events = (
        db_session.execute(
            select(EventLog)
            .where(EventLog.store_id.in_([s_utc, s_blr]))
            .order_by(EventLog.ledger_seq.asc())
        )
        .scalars()
        .all()
    )
    for ev in replay_events:
        if ev.event_type in (EventType.SALE.value, EventType.RETURN.value, EventType.VOID.value):
            apply_sale_return_void_event(db_session, generation_id=gen2.generation_id, event_row=ev)
        elif ev.event_type == EventType.BUSINESS_DAY_CLOSED.value:
            assert ev.store_id is not None
            assert ev.economic_business_date is not None
            seal_store_day_projection(
                db_session,
                generation_id=gen2.generation_id,
                store_id=ev.store_id,
                business_date=ev.economic_business_date,
                close_event_id=ev.event_id,
                closed_at=ev.decision_at,
            )
    db_session.flush()

    live_totals = [
        (r.store_id, r.business_date, r.gross_sales_minor, r.returns_minor, r.voids_minor, r.adjustments_minor, r.net_total_minor, r.is_closed)
        for r in db_session.execute(
            select(StoreDayTotal)
            .where(StoreDayTotal.generation_id == 1, StoreDayTotal.store_id.in_([s_utc, s_blr]))
            .order_by(StoreDayTotal.store_id, StoreDayTotal.business_date)
        )
        .scalars()
        .all()
    ]
    replay_totals = [
        (r.store_id, r.business_date, r.gross_sales_minor, r.returns_minor, r.voids_minor, r.adjustments_minor, r.net_total_minor, r.is_closed)
        for r in db_session.execute(
            select(StoreDayTotal)
            .where(StoreDayTotal.generation_id == gen2.generation_id, StoreDayTotal.store_id.in_([s_utc, s_blr]))
            .order_by(StoreDayTotal.store_id, StoreDayTotal.business_date)
        )
        .scalars()
        .all()
    ]
    assert replay_totals == live_totals
    db_session.rollback()  # clean up test shadow generation


def test_concurrent_returns_voids_and_day_close_race_on_real_postgresql(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    stores = _create_isolated_stores(db_session, uuid.uuid4().hex[:6])
    s_utc = stores["UTC"]
    t_now = datetime(2026, 12, 8, 15, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t_now)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-race")
    )
    app2 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api2-race")
    )

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # 1. Concurrent returns exceeding sale amount: sale=1000, 4 concurrent returns of 400 each -> at most 2 accepted (<= 1000)
            assert (
                c1.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_utc, "S-CONC-RET", 1000, t_now)]},
                ).status_code
                == 200
            )

            b_ret = threading.Barrier(4, timeout=5)

            def do_ret(client: TestClient, idx: int) -> int:
                b_ret.wait()
                resp = client.post(
                    "/api/v1/events/batch",
                    json={"events": [_return_ev(s_utc, f"R-CONC-{idx}", "S-CONC-RET", 400, t_now)]},
                )
                assert resp.status_code == 200
                return resp.json()["accepted"]

            with ThreadPoolExecutor(max_workers=4) as pool:
                accepted_sum = sum(
                    f.result(timeout=10)
                    for f in [pool.submit(do_ret, c1 if i % 2 == 0 else c2, i) for i in range(4)]
                )
            assert accepted_sum == 2

            # 2. Concurrent competing voids on same sale -> exactly 1 accepted void
            assert (
                c1.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_utc, "S-CONC-VOID", 500, t_now)]},
                ).status_code
                == 200
            )
            b_void = threading.Barrier(2, timeout=5)

            def do_void(client: TestClient, vid: str) -> int:
                b_void.wait()
                resp = client.post(
                    "/api/v1/events/batch",
                    json={"events": [_void_ev(s_utc, vid, "S-CONC-VOID", t_now)]},
                )
                assert resp.status_code == 200
                return resp.json()["accepted"]

            with ThreadPoolExecutor(max_workers=2) as pool:
                v_accepted = sum(
                    f.result(timeout=10)
                    for f in (pool.submit(do_void, c1, "V-CONC-1"), pool.submit(do_void, c2, "V-CONC-2"))
                )
            assert v_accepted == 1

            # 3. Concurrent day-close vs sale ingestion race on 2026-12-08
            b_close = threading.Barrier(3, timeout=5)

            def do_close(client: TestClient) -> dict:
                b_close.wait()
                r = client.post(f"/api/v1/stores/{s_utc}/day-close", json={"business_date": "2026-12-08"})
                assert r.status_code == 200
                return r.json()

            def do_late_or_normal_sale(client: TestClient) -> dict:
                b_close.wait()
                r = client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_utc, "S-CLOSE-RACE", 1111, t_now)]},
                )
                assert r.status_code == 200
                return r.json()

            with ThreadPoolExecutor(max_workers=3) as pool:
                f_c1 = pool.submit(do_close, c1)
                f_c2 = pool.submit(do_close, c2)
                f_sale = pool.submit(do_late_or_normal_sale, c1)
                rc1, rc2, rsale = f_c1.result(timeout=10), f_c2.result(timeout=10), f_sale.result(timeout=10)

            # Exactly one close event was newly created across the two concurrent closes
            assert [rc1["already_closed"], rc2["already_closed"]].count(False) == 1
            assert rc1["close_event_id"] == rc2["close_event_id"]
            assert rsale["accepted"] == 1

            # Either S-CLOSE-RACE landed in closed 2026-12-08 OR became +1111 adjustment on 2026-12-09.
            # Independent accounting breakdown on 2026-12-08 before S-CLOSE-RACE:
            #   gross = 1000 (S-CONC-RET) + 500 (S-CONC-VOID) = 1500
            #   returns = 400 + 400 = 800
            #   voids = 500
            #   base net = 1500 - 800 - 500 = 200
            # Adding S-CLOSE-RACE (1111) yields total net conservation across 12-08 + 12-09 = 200 + 1111 = 1311.
            d_08 = c1.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-08").json()
            d_09 = c1.get(f"/api/v1/stores/{s_utc}/totals?business_date=2026-12-09").json()
            assert d_08["is_closed"] is True
            assert d_08["returns_minor"] == 800
            assert d_08["voids_minor"] == 500
            assert d_08["adjustments_minor"] == 0
            assert d_09["gross_sales_minor"] == 0
            assert d_09["returns_minor"] == 0
            assert d_09["voids_minor"] == 0
            assert d_08["net_total_minor"] + d_09["net_total_minor"] == 1311
            assert (
                d_08["gross_sales_minor"] == 2611
                and d_08["net_total_minor"] == 1311
                and d_09["adjustments_minor"] == 0
                and d_09["net_total_minor"] == 0
            ) or (
                d_08["gross_sales_minor"] == 1500
                and d_08["net_total_minor"] == 200
                and d_09["adjustments_minor"] == 1111
                and d_09["net_total_minor"] == 1111
            )

            # Verify persisted database rows directly match the API totals
            db_session.expire_all()
            db_rows = (
                db_session.execute(
                    select(StoreDayTotal)
                    .where(StoreDayTotal.generation_id == 1, StoreDayTotal.store_id == s_utc)
                    .order_by(StoreDayTotal.business_date)
                )
                .scalars()
                .all()
            )
            assert sum(r.net_total_minor for r in db_rows) == 1311
            assert sum(r.gross_sales_minor + r.adjustments_minor for r in db_rows) == 2611
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_dst_close_boundaries_end_to_end_on_postgresql(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Verify nonexistent (America/New_York 2026-03-08) and ambiguous (Europe/Berlin 2026-10-25)
    DST cutoffs in real PostgreSQL + simulation clock without wall-clock sleeps.
    """
    suffix = uuid.uuid4().hex[:6]
    s_ny = f"M2-DST-NY-{suffix}"
    s_ber = f"M2-DST-BER-{suffix}"
    db_session.execute(
        pg_insert(Store)
        .values(
            [
                {"store_id": s_ny, "timezone": "America/New_York", "cutoff_minute": 120, "enabled": True},
                {"store_id": s_ber, "timezone": "Europe/Berlin", "cutoff_minute": 120, "enabled": True},
            ]
        )
        .on_conflict_do_nothing(index_elements=["store_id"])
    )
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    prod_app = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="production", app_simulation_mode=False)
    )
    sim_app = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api-dst")
    )

    try:
        # 1. America/New_York 2026-03-08 (nonexistent 02:00 -> first valid instant 07:00 UTC)
        t_ny_before = datetime(2026, 3, 8, 6, 59, 59, tzinfo=timezone.utc)
        t_ny_at = datetime(2026, 3, 8, 7, 0, 0, tzinfo=timezone.utc)
        t_ny_after = datetime(2026, 3, 8, 7, 0, 1, tzinfo=timezone.utc)

        initialize_simulation_clock(db_session, t_ny_before)
        db_session.commit()

        with TestClient(sim_app) as client:
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ny, "NY-BEFORE", 500, t_ny_before)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ny}/totals?business_date=2026-03-07").json()["gross_sales_minor"] == 500

            # Advance exactly to 07:00:00Z (first valid instant after gap) -> auto-closes 2026-03-07 on next NY ingest
            advance_simulation_clock_by(db_session, t_ny_at - t_ny_before)
            db_session.commit()
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ny, "NY-AT", 700, t_ny_at)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ny}/totals?business_date=2026-03-07").json()["is_closed"] is True
            assert client.get(f"/api/v1/stores/{s_ny}/totals?business_date=2026-03-08").json()["gross_sales_minor"] == 700

            # Immediately after (07:00:01Z) also belongs to 2026-03-08
            advance_simulation_clock_by(db_session, t_ny_after - t_ny_at)
            db_session.commit()
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ny, "NY-AFTER", 300, t_ny_after)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ny}/totals?business_date=2026-03-08").json()["gross_sales_minor"] == 1000

        # 2. Europe/Berlin 2026-10-25 (ambiguous 02:00 -> fold=0 first occurrence 00:00:00Z)
        t_ber_before = datetime(2026, 10, 24, 23, 59, 59, tzinfo=timezone.utc)
        t_ber_at = datetime(2026, 10, 25, 0, 0, 0, tzinfo=timezone.utc)
        t_ber_after = datetime(2026, 10, 25, 0, 0, 1, tzinfo=timezone.utc)
        t_ber_second_0200 = datetime(2026, 10, 25, 1, 0, 0, tzinfo=timezone.utc)

        advance_simulation_clock_by(db_session, t_ber_before - t_ny_after)
        db_session.commit()

        with TestClient(sim_app) as client:
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ber, "BER-BEFORE", 400, t_ber_before)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ber}/totals?business_date=2026-10-24").json()["gross_sales_minor"] == 400

            # Advance to first 02:00 CEST (00:00:00Z) -> closes 2026-10-24, posts to 2026-10-25
            advance_simulation_clock_by(db_session, t_ber_at - t_ber_before)
            db_session.commit()
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ber, "BER-AT-FOLD0", 600, t_ber_at)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ber}/totals?business_date=2026-10-24").json()["is_closed"] is True
            assert client.get(f"/api/v1/stores/{s_ber}/totals?business_date=2026-10-25").json()["gross_sales_minor"] == 600

            # Immediately after (00:00:01Z) and at second 02:00 CET (01:00:00Z) both stay on 2026-10-25
            advance_simulation_clock_by(db_session, t_ber_after - t_ber_at)
            db_session.commit()
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ber, "BER-AFTER", 100, t_ber_after)]},
                ).status_code
                == 200
            )
            advance_simulation_clock_by(db_session, t_ber_second_0200 - t_ber_after)
            db_session.commit()
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={"events": [_sale_ev(s_ber, "BER-SECOND-0200", 200, t_ber_second_0200)]},
                ).status_code
                == 200
            )
            assert client.get(f"/api/v1/stores/{s_ber}/totals?business_date=2026-10-25").json()["gross_sales_minor"] == 900
    finally:
        prod_app.state.engine.dispose()
        sim_app.state.engine.dispose()
