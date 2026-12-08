"""PostgreSQL integration tests for M5 Atomic Shadow Rebuild, Failure Recovery & Concurrency."""

from __future__ import annotations

import hashlib
import os
import random
import threading
import time
import tracemalloc
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from alembic import command
from fastapi.testclient import TestClient
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings
from app.core.errors import RebuildInvariantError
from app.db.models import (
    ApiIdempotency,
    EventLog,
    ProjectionGeneration,
    Store,
)
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from app.services.rebuild import rebuild_projection_generation
from harness.clock_control import advance_simulation_clock_by, initialize_simulation_clock
from tests.integration.conftest import build_alembic_config


def _runtime_db_url(admin_db_url: str) -> str:
    password = os.environ.get("RUNTIME_DB_PASSWORD", "ledger_runtime_dev")
    prefix, rest = admin_db_url.split("://", 1)
    _, host_and_db = rest.split("@", 1)
    return f"{prefix}://ledger_runtime:{password}@{host_and_db}"


@pytest.fixture()
def sim_clock_guard(db_session: Session):
    yield
    db_session.rollback()
    db_session.execute(
        text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1")
    )
    db_session.commit()


def test_rebuild_from_fresh_empty_journal(
    test_db_url: str,
    sim_clock_guard: None,
) -> None:
    """Test #1: Rebuild on an empty event journal produces empty SHA-256 and matches cleanly."""
    alembic_cfg = build_alembic_config(test_db_url)
    command.downgrade(alembic_cfg, "base")
    command.upgrade(alembic_cfg, "head")

    rt_url = _runtime_db_url(test_db_url)
    app = create_app(
        settings=Settings(
            _env_file=None,
            database_url=rt_url,
            deployment_profile="production",
            app_simulation_mode=False,
            replica_id="api1-m5-empty",
        )
    )
    try:
        with TestClient(app) as client:
            r = client.post("/api/v1/admin/rebuild")
            assert r.status_code == 200
            body = r.json()
            assert body["previous_generation_id"] == 1
            assert body["new_generation_id"] == 2
            assert body["status"] == "ACTIVE"
            assert body["replayed_event_count"] == 0
            assert body["hashes_match"] is True
            assert body["previous_sha256"] == hashlib.sha256(b"").hexdigest()
            assert body["new_sha256"] == hashlib.sha256(b"").hexdigest()
            assert all(body["validation_results"].values()) is True
    finally:
        app.state.engine.dispose()


def test_full_multi_domain_rebuild_repeated_parity_and_invariants(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Tests #2-#10: Full sales/returns/voids/day-close/late-adj/giftcard/loyalty rebuild & repeated SHA-256 parity."""
    suffix = uuid.uuid4().hex[:6]
    s1 = f"M5-NYC-{suffix}"
    s2 = f"M5-UTC-{suffix}"
    db_session.execute(
        pg_insert(Store)
        .values(
            [
                {"store_id": s1, "timezone": "America/New_York", "cutoff_minute": 120, "enabled": True},
                {"store_id": s2, "timezone": "UTC", "cutoff_minute": 120, "enabled": True},
            ]
        )
        .on_conflict_do_nothing(index_elements=["store_id"])
    )
    # 2026-12-08 15:00 UTC == 10:00 America/New_York
    t0 = datetime(2026, 12, 8, 15, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app1 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api1-m5")
    )
    app2 = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api2-m5")
    )

    sale1 = f"M5-S1-{suffix}"
    sale2 = f"M5-S2-{suffix}"
    card_fin = f"M5-GC-FIN-{suffix}"
    card_over = f"M5-GC-OVR-{suffix}"
    loy_acc = f"M5-LOY-{suffix}"

    try:
        with TestClient(app1) as c1, TestClient(app2) as c2:
            # --- Domain 1: Sales, orphan return/void, closed day, and late adjustment ---
            ret_orphan_eid = uuid.uuid4()
            void_sale2_eid = uuid.uuid4()
            assert (
                c1.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(ret_orphan_eid),
                                "event_type": "return",
                                "store_id": s2,
                                "terminal_id": "T1",
                                "occurred_at": (t0 - timedelta(minutes=10)).isoformat(),
                                "payload": {"return_id": f"R-ORPH-{suffix}", "original_sale_id": sale1, "amount_minor": 400},
                            },
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "sale",
                                "store_id": s1,
                                "terminal_id": "T1",
                                "occurred_at": t0.isoformat(),
                                "payload": {"sale_id": sale1, "amount_minor": 2000},
                            },
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "sale",
                                "store_id": s2,
                                "terminal_id": "T1",
                                "occurred_at": t0.isoformat(),
                                "payload": {"sale_id": sale2, "amount_minor": 1500},
                            },
                            {
                                "event_id": str(void_sale2_eid),
                                "event_type": "void",
                                "store_id": s2,
                                "terminal_id": "T1",
                                "occurred_at": t0.isoformat(),
                                "payload": {"void_id": f"V-{suffix}", "target_sale_id": sale2},
                            },
                        ]
                    },
                ).status_code
                == 200
            )

            # Advance clock past 2026-12-08 02:00 next-day close (2026-12-09 08:00Z = 03:00 EST)
            advance_simulation_clock_by(db_session, timedelta(hours=17))
            db_session.commit()

            assert c1.post(f"/api/v1/stores/{s1}/day-close", json={"business_date": "2026-12-08"}).status_code == 200
            assert c2.post(f"/api/v1/stores/{s2}/day-close", json={"business_date": "2026-12-08"}).status_code == 200

            # Late return against sale1 on closed 2026-12-08 -> linked adjustment on 2026-12-09
            assert (
                c2.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "return",
                                "store_id": s1,
                                "terminal_id": "T2",
                                "occurred_at": t0.isoformat(),
                                "payload": {"return_id": f"R-LATE-{suffix}", "original_sale_id": sale1, "amount_minor": 300},
                            }
                        ]
                    },
                ).json()["accepted"]
                == 1
            )

            # --- Domain 2: Gift cards (finalized lease + offline overspend + scheduler expiry release) ---
            t_cur = t0 + timedelta(hours=17)
            exp = t_cur + timedelta(hours=4)
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_fin}/load",
                    headers={"Idempotency-Key": f"load-{card_fin}"},
                    json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
                ).status_code
                == 201
            )
            assert (
                c2.post(
                    f"/api/v1/giftcards/{card_fin}/leases",
                    headers={"Idempotency-Key": f"lease-{card_fin}"},
                    json={"lease_id": f"LF-{suffix}", "store_id": s1, "terminal_id": "T1", "allowance_minor": 2000, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )

            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_over}/load",
                    headers={"Idempotency-Key": f"load-{card_over}"},
                    json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
                ).status_code
                == 201
            )
            assert (
                c1.post(
                    f"/api/v1/giftcards/{card_over}/leases",
                    headers={"Idempotency-Key": f"l1-{card_over}"},
                    json={"lease_id": f"LO1-{suffix}", "store_id": s1, "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )
            assert (
                c2.post(
                    f"/api/v1/giftcards/{card_over}/leases",
                    headers={"Idempotency-Key": f"l2-{card_over}"},
                    json={"lease_id": f"LO2-{suffix}", "store_id": s2, "terminal_id": "T1", "allowance_minor": 2500, "expires_at": exp.isoformat()},
                ).status_code
                == 201
            )

            advance_simulation_clock_by(db_session, timedelta(minutes=10))
            db_session.commit()

            assert (
                c1.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "giftcard_redeem",
                                "store_id": s1,
                                "terminal_id": "T1",
                                "occurred_at": (t_cur + timedelta(minutes=2)).isoformat(),
                                "payload": {"card_id": card_fin, "amount_minor": 700, "mode": "offline", "lease_id": f"LF-{suffix}", "lease_seq": 1},
                            },
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "giftcard_redeem",
                                "store_id": s1,
                                "terminal_id": "T1",
                                "occurred_at": (t_cur + timedelta(minutes=3)).isoformat(),
                                "payload": {"card_id": card_over, "amount_minor": 2500, "mode": "offline", "lease_id": f"LO1-{suffix}", "lease_seq": 1},
                            },
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "giftcard_redeem",
                                "store_id": s2,
                                "terminal_id": "T1",
                                "occurred_at": (t_cur + timedelta(minutes=4)).isoformat(),
                                "payload": {"card_id": card_over, "amount_minor": 2500, "mode": "offline", "lease_id": f"LO2-{suffix}", "lease_seq": 1},
                            },
                        ]
                    },
                ).json()["accepted"]
                == 3
            )
            # Finalize LF cleanly at lease_seq=1
            assert (
                c2.post(
                    f"/api/v1/giftcards/{card_fin}/leases/LF-{suffix}/release",
                    headers={"Idempotency-Key": f"fin-{suffix}"},
                    json={"store_id": s1, "terminal_id": "T1", "terminal_finalized": True, "final_seq": 1, "finalized_at": (t_cur + timedelta(minutes=10)).isoformat()},
                ).status_code
                == 200
            )

            # --- Domain 3: Loyalty opening balance, shuffled earns/burns negative -> recovery ---
            assert (
                c1.post(
                    f"/api/v1/loyalty/{loy_acc}/opening-balance",
                    headers={"Idempotency-Key": f"loy-open-{suffix}"},
                    json={"points": 500},
                ).status_code
                == 201
            )
            loy_evs = [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "loyalty_burn",
                    "store_id": s1,
                    "terminal_id": "T1",
                    "occurred_at": (t_cur + timedelta(minutes=1)).isoformat(),
                    "payload": {"account_id": loy_acc, "points": 400, "mode": "offline"},
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "loyalty_burn",
                    "store_id": s2,
                    "terminal_id": "T1",
                    "occurred_at": (t_cur + timedelta(minutes=2)).isoformat(),
                    "payload": {"account_id": loy_acc, "points": 300, "mode": "offline"},
                },
            ]
            random.Random(99).shuffle(loy_evs)
            assert c1.post("/api/v1/events/batch", json={"events": loy_evs}).json()["accepted"] == 2
            assert c2.get(f"/api/v1/loyalty/{loy_acc}").json()["status"] == "NEGATIVE_BALANCE"

            # Subsequent earn recovers balance to +150
            assert (
                c2.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "loyalty_earn",
                                "store_id": s1,
                                "terminal_id": "T1",
                                "occurred_at": (t_cur + timedelta(minutes=5)).isoformat(),
                                "payload": {"account_id": loy_acc, "points": 350},
                            }
                        ]
                    },
                ).json()["accepted"]
                == 1
            )

            # Snapshot live reads BEFORE rebuild
            pre_s1_close = c1.get(f"/api/v1/stores/{s1}/totals", params={"business_date": "2026-12-08"}).json()
            pre_s1_adj = c1.get(f"/api/v1/stores/{s1}/totals", params={"business_date": "2026-12-09"}).json()
            pre_s2_close = c2.get(f"/api/v1/stores/{s2}/totals", params={"business_date": "2026-12-08"}).json()
            pre_gc_fin = c1.get(f"/api/v1/giftcards/{card_fin}").json()
            pre_gc_over = c2.get(f"/api/v1/giftcards/{card_over}").json()
            pre_loy = c1.get(f"/api/v1/loyalty/{loy_acc}").json()
            pre_evlog_count = db_session.execute(text("SELECT COUNT(*) FROM event_log")).scalar_one()
            pre_idem_count = db_session.execute(text("SELECT COUNT(*) FROM api_idempotency")).scalar_one()

            # --- Execute first Rebuild (measured timing + tracemalloc peak memory) ---
            tracemalloc.start()
            reb1 = c1.post("/api/v1/admin/rebuild")
            _, peak_mem = tracemalloc.get_traced_memory()
            tracemalloc.stop()
            assert reb1.status_code == 200
            r1_body = reb1.json()
            assert r1_body["status"] == "ACTIVE"
            assert r1_body["hashes_match"] is True
            assert r1_body["previous_sha256"] == r1_body["new_sha256"]
            assert r1_body["replayed_event_count"] == pre_evlog_count
            assert all(r1_body["validation_results"].values()) is True
            assert r1_body["duration_ms"] >= 0.0
            assert peak_mem > 0

            g2 = r1_body["new_generation_id"]
            g1 = r1_body["previous_generation_id"]
            assert g2 > g1

            # Verify event_log and api_idempotency untouched, generation lifecycle updated
            assert db_session.execute(text("SELECT COUNT(*) FROM event_log")).scalar_one() == pre_evlog_count
            assert db_session.execute(text("SELECT COUNT(*) FROM api_idempotency")).scalar_one() == pre_idem_count
            db_session.expire_all()
            assert db_session.get(ProjectionGeneration, g1).status == "RETIRED"
            assert db_session.get(ProjectionGeneration, g2).status == "ACTIVE"
            assert db_session.get(ProjectionGeneration, g2).totals_sha256 == r1_body["new_sha256"]

            # Verify Test #14: Queries after pointer swap use new generation g2 & match pre-rebuild content 100%
            post_s1_close = c2.get(f"/api/v1/stores/{s1}/totals", params={"business_date": "2026-12-08"}).json()
            post_s1_adj = c2.get(f"/api/v1/stores/{s1}/totals", params={"business_date": "2026-12-09"}).json()
            post_s2_close = c1.get(f"/api/v1/stores/{s2}/totals", params={"business_date": "2026-12-08"}).json()
            post_gc_fin = c2.get(f"/api/v1/giftcards/{card_fin}").json()
            post_gc_over = c1.get(f"/api/v1/giftcards/{card_over}").json()
            post_loy = c2.get(f"/api/v1/loyalty/{loy_acc}").json()

            assert post_s1_close["generation_id"] == g2
            assert post_gc_fin["generation_id"] == g2
            assert post_loy["generation_id"] == g2

            def _norm_tot(obj: dict) -> dict:
                out = {k: v for k, v in obj.items() if k not in {"generation_id", "adjustments"}}
                out["adjustments"] = [
                    {ak: av for ak, av in a.items() if ak != "entry_id"}
                    for a in obj["adjustments"]
                ]
                return out

            for pre, post in (
                (pre_s1_close, post_s1_close),
                (pre_s1_adj, post_s1_adj),
                (pre_s2_close, post_s2_close),
            ):
                assert _norm_tot(post) == _norm_tot(pre)
            for pre, post in ((pre_gc_fin, post_gc_fin), (pre_gc_over, post_gc_over), (pre_loy, post_loy)):
                assert post["current_balance_minor" if "current_balance_minor" in post else "current_balance_points"] == pre["current_balance_minor" if "current_balance_minor" in pre else "current_balance_points"]
                assert post["status"] == pre["status"]

            # Test #10: Repeated rebuild via replica 2 produces identical SHA-256
            reb2 = c2.post("/api/v1/admin/rebuild")
            assert reb2.status_code == 200
            r2_body = reb2.json()
            assert r2_body["previous_generation_id"] == g2
            assert r2_body["new_generation_id"] > g2
            assert r2_body["hashes_match"] is True
            assert r2_body["new_sha256"] == r1_body["new_sha256"]
    finally:
        app1.state.engine.dispose()
        app2.state.engine.dispose()


def test_failure_injection_and_concurrent_readers_writers_during_rebuild(
    test_db_url: str,
    db_session: Session,
    sim_clock_guard: None,
) -> None:
    """Tests #11-#13: Mid-rebuild failure leaves active pointer intact; readers non-blocking; writer serialized."""
    suffix = uuid.uuid4().hex[:6]
    store_id = f"M5-CONC-{suffix}"
    db_session.execute(
        pg_insert(Store)
        .values({"store_id": store_id, "timezone": "UTC", "cutoff_minute": 120, "enabled": True})
        .on_conflict_do_nothing(index_elements=["store_id"])
    )
    t0 = datetime(2026, 12, 8, 18, 0, 0, tzinfo=timezone.utc)
    initialize_simulation_clock(db_session, t0)
    db_session.commit()

    rt_url = _runtime_db_url(test_db_url)
    app = create_app(
        settings=Settings(_env_file=None, database_url=rt_url, deployment_profile="test", app_simulation_mode=True, replica_id="api-m5-conc")
    )
    card_id = f"M5-GC-CONC-{suffix}"
    acc_id = f"M5-ACC-CONC-{suffix}"

    try:
        with TestClient(app) as client:
            assert (
                client.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "sale",
                                "store_id": store_id,
                                "terminal_id": "T1",
                                "occurred_at": t0.isoformat(),
                                "payload": {"sale_id": f"M5-C-S1-{suffix}", "amount_minor": 1200},
                            }
                        ]
                    },
                ).json()["accepted"]
                == 1
            )
            assert (
                client.post(
                    f"/api/v1/giftcards/{card_id}/load",
                    headers={"Idempotency-Key": f"c-gc-{suffix}"},
                    json={"amount_minor": 1000, "max_exposure_minor": 500, "max_store_allowance_minor": 500},
                ).status_code
                == 201
            )
            assert (
                client.post(
                    f"/api/v1/loyalty/{acc_id}/opening-balance",
                    headers={"Idempotency-Key": f"c-loy-{suffix}"},
                    json={"points": 250},
                ).status_code
                == 201
            )

            active_before = db_session.execute(
                text("SELECT active_generation_id FROM projection_control WHERE id = 1")
            ).scalar_one()

            # 1. Test #11: Mid-rebuild failure leaves active generation untouched and commits no partial data
            def crash_hook(sess: Session, building_gen_id: int) -> None:
                # Confirm building rows exist inside uncommitted TX, then fail before pointer switch
                cnt = sess.execute(
                    text("SELECT COUNT(*) FROM store_day_totals WHERE generation_id = :g"),
                    {"g": building_gen_id},
                ).scalar_one()
                assert int(cnt) >= 1
                raise RebuildInvariantError("INJECTED_REBUILD_ABORT", "Simulated mid-rebuild failure")

            with pytest.raises(RebuildInvariantError, match="Simulated mid-rebuild failure"):
                rebuild_projection_generation(
                    app.state.session_factory,
                    settings=app.state.settings,
                    on_before_switch_hook=crash_hook,
                )

            db_session.expire_all()
            assert (
                db_session.execute(
                    text("SELECT active_generation_id FROM projection_control WHERE id = 1")
                ).scalar_one()
                == active_before
            )
            assert (
                db_session.execute(
                    text("SELECT COUNT(*) FROM projection_generations WHERE status = 'BUILDING'")
                ).scalar_one()
                == 0
            )

            # 2. Tests #12 & #13: Pause mid-rebuild while writer_gate FOR UPDATE is held:
            #    - Readers keep reading complete active_before (non-blocking MVCC!)
            #    - Writer blocks behind writer_gate and finishes only AFTER rebuild commits!
            rebuild_inside = threading.Event()
            release_rebuild = threading.Event()
            timeline: list[tuple[str, float]] = []
            tl_lock = threading.Lock()

            def pause_hook(sess: Session, building_gen_id: int) -> None:
                rebuild_inside.set()
                assert release_rebuild.wait(timeout=15)

            def run_rebuild() -> dict:
                res = rebuild_projection_generation(
                    app.state.session_factory,
                    settings=app.state.settings,
                    on_before_switch_hook=pause_hook,
                )
                with tl_lock:
                    timeline.append(("rebuild_committed", time.monotonic()))
                return res.model_dump()

            def run_reader() -> None:
                assert rebuild_inside.wait(timeout=10)
                for _ in range(5):
                    r_tot = client.get(f"/api/v1/stores/{store_id}/totals", params={"business_date": "2026-12-08"})
                    r_gc = client.get(f"/api/v1/giftcards/{card_id}")
                    r_loy = client.get(f"/api/v1/loyalty/{acc_id}")
                    assert r_tot.status_code == 200 and r_tot.json()["generation_id"] == active_before
                    assert r_tot.json()["gross_sales_minor"] == 1200
                    assert r_gc.status_code == 200 and r_gc.json()["generation_id"] == active_before
                    assert r_loy.status_code == 200 and r_loy.json()["generation_id"] == active_before
                with tl_lock:
                    timeline.append(("readers_finished_during_rebuild", time.monotonic()))

            late_sale_id = f"M5-AFTER-{suffix}"

            def run_writer() -> int:
                assert rebuild_inside.wait(timeout=10)
                # Ensure reader finishes during the rebuild pause before writer acquires/waits cleanly
                time.sleep(0.15)
                r_w = client.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "sale",
                                "store_id": store_id,
                                "terminal_id": "T1",
                                "occurred_at": t0.isoformat(),
                                "payload": {"sale_id": late_sale_id, "amount_minor": 300},
                            }
                        ]
                    },
                )
                with tl_lock:
                    timeline.append(("writer_finished", time.monotonic()))
                return r_w.status_code

            with ThreadPoolExecutor(max_workers=3) as pool:
                f_reb = pool.submit(run_rebuild)
                f_rd = pool.submit(run_reader)
                f_wr = pool.submit(run_writer)

                # Wait until readers complete non-blockingly WHILE rebuild holds writer_gate
                f_rd.result(timeout=10)
                time.sleep(0.2)
                release_rebuild.set()

                reb_res = f_reb.result(timeout=15)
                wr_code = f_wr.result(timeout=15)

            assert wr_code == 200
            t_map = dict(timeline)
            assert t_map["readers_finished_during_rebuild"] < t_map["rebuild_committed"]
            assert t_map["writer_finished"] >= t_map["rebuild_committed"]

            # Subsequent read sees new generation AND writer's post-rebuild sale (1200 + 300 = 1500)
            after_tot = client.get(f"/api/v1/stores/{store_id}/totals", params={"business_date": "2026-12-08"}).json()
            assert after_tot["generation_id"] == reb_res["new_generation_id"]
            assert after_tot["gross_sales_minor"] == 1500
    finally:
        app.state.engine.dispose()
