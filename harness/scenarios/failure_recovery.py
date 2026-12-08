"""Failure and recovery chaos verification scenarios for M6."""

from __future__ import annotations

import subprocess
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import httpx
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings
from app.core.errors import RebuildInvariantError
from app.jobs.scheduler import SchedulerShell
from app.main import create_app
from app.services.rebuild import rebuild_projection_generation
from harness.clock_control import advance_simulation_clock_by, initialize_simulation_clock


@dataclass(frozen=True, slots=True)
class FailureScenarioOutcome:
    name: str
    passed: bool
    detail: str


def _wait_ready_both_replicas(base_url: str, *, timeout_s: float = 40.0) -> set[str]:
    deadline = time.monotonic() + timeout_s
    seen: set[str] = set()
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{base_url}/health/ready", timeout=3.0)
            if r.status_code == 200:
                rep = r.headers.get("X-Replica-Id", "")
                if rep:
                    seen.add(rep)
                if seen >= {"api1", "api2"}:
                    return seen
        except Exception:
            pass
        time.sleep(0.5)
    return seen


def run_all_failure_scenarios(
    *,
    base_url: str,
    admin_db_url: str,
    runtime_db_url: str,
) -> list[FailureScenarioOutcome]:
    """Execute 7 mandatory failure and recovery checks against the live stack."""
    outcomes: list[FailureScenarioOutcome] = []
    suffix = uuid.uuid4().hex[:6]
    eng = create_engine(admin_db_url, pool_pre_ping=True, future=True)
    fail_store = f"HFAIL-{suffix}"
    with Session(eng) as s:
        s.execute(
            text(
                "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                "VALUES (:sid, 'UTC', 120, true) ON CONFLICT (store_id) DO NOTHING"
            ),
            {"sid": fail_store},
        )
        s.commit()

    # 1. Replica termination during load + clean restart
    try:
        subprocess.run(
            ["docker", "compose", "stop", "api2"],
            check=True,
            capture_output=True,
            text=True,
        )
        # During single-replica degraded operation, reads & writes through Nginx still succeed via api1
        ev_single = {
            "event_id": str(uuid.uuid4()),
            "event_type": "sale",
            "store_id": fail_store,
            "terminal_id": "T1",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"sale_id": f"HFAIL-S1-{suffix}", "amount_minor": 1000},
        }
        r_single = httpx.post(f"{base_url}/api/v1/events/batch", json={"events": [ev_single]}, timeout=10.0)
        assert r_single.status_code == 200 and r_single.json()["accepted"] == 1
        assert r_single.headers.get("X-Replica-Id") == "api1"

        subprocess.run(
            ["docker", "compose", "start", "api2"],
            check=True,
            capture_output=True,
            text=True,
        )
        seen = _wait_ready_both_replicas(base_url, timeout_s=45.0)
        assert seen >= {"api1", "api2"}, f"Expected both replicas healthy, got {seen}"
        outcomes.append(
            FailureScenarioOutcome(
                name="replica_termination_during_load",
                passed=True,
                detail=f"Stopped api2 cleanly, served batch on api1, restarted api2 ({sorted(seen)} healthy).",
            )
        )
    except Exception as exc:
        subprocess.run(["docker", "compose", "start", "api2"], check=False, capture_output=True)
        outcomes.append(
            FailureScenarioOutcome(name="replica_termination_during_load", passed=False, detail=str(exc))
        )

    # 2. API request timeout & safe idempotent retry
    try:
        ev_to = {
            "event_id": str(uuid.uuid4()),
            "event_type": "sale",
            "store_id": fail_store,
            "terminal_id": "T1",
            "occurred_at": datetime.now(timezone.utc).isoformat(),
            "payload": {"sale_id": f"HFAIL-TO-{suffix}", "amount_minor": 700},
        }
        # First provoke client read timeout (1ms), then retry cleanly with normal timeout
        timed_out = False
        try:
            httpx.post(f"{base_url}/api/v1/events/batch", json={"events": [ev_to]}, timeout=0.001)
        except httpx.TimeoutException:
            timed_out = True
        r_retry1 = httpx.post(f"{base_url}/api/v1/events/batch", json={"events": [ev_to]}, timeout=10.0)
        r_retry2 = httpx.post(f"{base_url}/api/v1/events/batch", json={"events": [ev_to]}, timeout=10.0)
        assert r_retry1.status_code == 200 and r_retry2.status_code == 200
        # Exactly 1 accepted total across retries (either retry1 accepted & retry2 dup, or both dup if initial beat 1ms)
        total_acc = r_retry1.json()["accepted"] + r_retry2.json()["accepted"]
        assert total_acc <= 1 and r_retry2.json()["duplicates"] == 1
        outcomes.append(
            FailureScenarioOutcome(
                name="api_timeout_and_idempotent_retry",
                passed=True,
                detail=f"timed_out={timed_out}; safe retry total_accepted={total_acc}, second_duplicates={r_retry2.json()['duplicates']}.",
            )
        )
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="api_timeout_and_idempotent_retry", passed=False, detail=str(exc))
        )

    # 3. Duplicate batch replay (50 identical events replayed across replicas)
    try:
        evs_dup = [
            {
                "event_id": str(uuid.uuid4()),
                "event_type": "sale",
                "store_id": fail_store,
                "terminal_id": "T1",
                "occurred_at": datetime.now(timezone.utc).isoformat(),
                "payload": {"sale_id": f"HFAIL-DUP-{suffix}-{i}", "amount_minor": 100},
            }
            for i in range(50)
        ]
        d1 = httpx.post(f"{base_url}/api/v1/events/batch", json={"events": evs_dup}, timeout=10.0).json()
        d2 = httpx.post(f"{base_url}/api/v1/events/batch", json={"events": evs_dup}, timeout=10.0).json()
        assert d1["accepted"] == 50 and d2["accepted"] == 0 and d2["duplicates"] == 50
        outcomes.append(
            FailureScenarioOutcome(
                name="duplicate_batch_replay",
                passed=True,
                detail="50-event batch replay accepted=50 initially, duplicates=50 accepted=0 on replay.",
            )
        )
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="duplicate_batch_replay", passed=False, detail=str(exc))
        )

    # 4. Database connection interruption & SQLAlchemy pool_pre_ping recovery
    try:
        with Session(eng) as s:
            killed = s.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE usename = 'ledger_runtime' AND pid <> pg_backend_pid() LIMIT 1"
                )
            ).scalars().all()
        # Subsequent requests across both replicas recover transparently
        for _ in range(4):
            rk = httpx.get(f"{base_url}/health/ready", timeout=5.0)
            assert rk.status_code == 200
        outcomes.append(
            FailureScenarioOutcome(
                name="database_connection_interruption",
                passed=True,
                detail=f"Terminated {len(killed)} runtime DB connection(s); Nginx/API pool_pre_ping recovered 200 OK.",
            )
        )
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="database_connection_interruption", passed=False, detail=str(exc))
        )

    # 5. Failed rebuild rollback (leaves active pointer & projections intact)
    try:
        rt_eng = create_engine(runtime_db_url, pool_pre_ping=True, future=True)
        rt_sf = sessionmaker(bind=rt_eng, autoflush=False, expire_on_commit=False)
        try:
            with Session(eng) as s:
                before_gen = s.execute(
                    text("SELECT active_generation_id FROM projection_control WHERE id = 1")
                ).scalar_one()

            def abort_hook(sess: Session, gen_id: int) -> None:
                raise RebuildInvariantError("INJECTED_ABORT", "M6 harness injected rebuild failure")

            aborted = False
            try:
                rebuild_projection_generation(
                    rt_sf,
                    settings=Settings(_env_file=None, database_url=runtime_db_url, deployment_profile="production", replica_id="fail-reb"),
                    on_before_switch_hook=abort_hook,
                )
            except RebuildInvariantError:
                aborted = True
            assert aborted is True
            with Session(eng) as s:
                after_gen = s.execute(
                    text("SELECT active_generation_id FROM projection_control WHERE id = 1")
                ).scalar_one()
                building = s.execute(
                    text("SELECT COUNT(*) FROM projection_generations WHERE status = 'BUILDING'")
                ).scalar_one()
            assert after_gen == before_gen and int(building) == 0
        finally:
            rt_eng.dispose()
        outcomes.append(
            FailureScenarioOutcome(
                name="failed_rebuild_rollback",
                passed=True,
                detail=f"Aborted rebuild preserved active_generation_id={before_gen} with 0 BUILDING rows.",
            )
        )
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="failed_rebuild_rollback", passed=False, detail=str(exc))
        )

    # 6. Day-close vs ingestion concurrency via Nginx
    try:
        race_store = f"HFAIL-RACE-{suffix}"
        with Session(eng) as s:
            s.execute(
                text(
                    "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                    "VALUES (:sid, 'UTC', 120, true) ON CONFLICT (store_id) DO NOTHING"
                ),
                {"sid": race_store},
            )
            s.commit()

        now_anchor = datetime.now(timezone.utc)
        past_ts = now_anchor - timedelta(hours=28)
        past_day = past_ts.date() - timedelta(days=1) if past_ts.hour < 2 else past_ts.date()
        bar = threading.Barrier(2, timeout=5)

        def do_close() -> dict:
            bar.wait()
            r = httpx.post(
                f"{base_url}/api/v1/stores/{race_store}/day-close",
                json={"business_date": past_day.isoformat()},
                timeout=10.0,
            )
            assert r.status_code == 200
            return r.json()

        def do_sale() -> dict:
            bar.wait()
            r = httpx.post(
                f"{base_url}/api/v1/events/batch",
                json={
                    "events": [
                        {
                            "event_id": str(uuid.uuid4()),
                            "event_type": "sale",
                            "store_id": race_store,
                            "terminal_id": "T1",
                            "occurred_at": past_ts.isoformat(),
                            "payload": {"sale_id": f"HFAIL-RC-{suffix}", "amount_minor": 1500},
                        }
                    ]
                },
                timeout=10.0,
            )
            assert r.status_code == 200
            return r.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_c = pool.submit(do_close)
            f_s = pool.submit(do_sale)
            c_res = f_c.result(timeout=15)
            s_res = f_s.result(timeout=15)
        assert s_res["accepted"] == 1, f"Expected accepted=1, got {s_res}"
        t_closed = httpx.get(
            f"{base_url}/api/v1/stores/{race_store}/totals",
            params={"business_date": past_day.isoformat()},
            timeout=5.0,
        ).json()
        now_utc = datetime.now(timezone.utc)
        today_bdate = now_utc.date() - timedelta(days=1) if now_utc.hour < 2 else now_utc.date()
        t_cur = httpx.get(
            f"{base_url}/api/v1/stores/{race_store}/totals",
            params={"business_date": today_bdate.isoformat()},
            timeout=5.0,
        ).json()
        assert (
            t_closed["net_total_minor"] + t_cur["net_total_minor"] == 1500
        ), f"closed={t_closed}, cur={t_cur}"
        assert t_closed["is_closed"] is True, f"closed={t_closed}"
        outcomes.append(
            FailureScenarioOutcome(
                name="day_close_vs_ingestion_concurrency",
                passed=True,
                detail=f"closed_day_net={t_closed['net_total_minor']}, open_day_adj={t_cur['adjustments_minor']}.",
            )
        )
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="day_close_vs_ingestion_concurrency", passed=False, detail=str(exc))
        )

    # 7. Gift-card lease expiry vs redemption sync boundary (isolated simulation session, clean clock reset)
    try:
        t0 = datetime(2026, 12, 8, 20, 0, 0, tzinfo=timezone.utc)
        exp = t0 + timedelta(hours=6)
        deadline = exp + timedelta(hours=48)
        sim_app = create_app(
            settings=Settings(
                _env_file=None,
                database_url=runtime_db_url,
                deployment_profile="test",
                app_simulation_mode=True,
                replica_id="fail-gc-sim",
            )
        )
        shell = SchedulerShell(
            settings=Settings(
                _env_file=None,
                database_url=runtime_db_url,
                deployment_profile="test",
                app_simulation_mode=True,
                replica_id="fail-gc-sched",
                scheduler_lock_key=20261291,
            )
        )
        try:
            with Session(eng) as s:
                initialize_simulation_clock(s, t0)
                s.commit()

            from fastapi.testclient import TestClient

            with TestClient(sim_app) as sc:
                cid = f"HFAIL-GC-{suffix}"
                lid = f"HFAIL-L-{suffix}"
                assert sc.post(
                    f"/api/v1/giftcards/{cid}/load",
                    headers={"Idempotency-Key": f"l-{cid}"},
                    json={"amount_minor": 2000, "max_exposure_minor": 1000, "max_store_allowance_minor": 2000},
                ).status_code == 201
                assert sc.post(
                    f"/api/v1/giftcards/{cid}/leases",
                    headers={"Idempotency-Key": f"ls-{lid}"},
                    json={"lease_id": lid, "store_id": fail_store, "terminal_id": "T1", "allowance_minor": 2000, "expires_at": exp.isoformat()},
                ).status_code == 201

                with Session(eng) as s:
                    advance_simulation_clock_by(s, deadline - t0)  # exactly == deadline
                    s.commit()
                assert shell.run_tick() is True  # does NOT release at equality
                r_at = sc.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "giftcard_redeem",
                                "store_id": fail_store,
                                "terminal_id": "T1",
                                "occurred_at": (exp - timedelta(minutes=1)).isoformat(),
                                "payload": {"card_id": cid, "amount_minor": 500, "mode": "offline", "lease_id": lid, "lease_seq": 1},
                            }
                        ]
                    },
                ).json()
                assert r_at["accepted"] == 1

                with Session(eng) as s:
                    advance_simulation_clock_by(s, timedelta(seconds=1))  # 1s past deadline
                    s.commit()
                r_after = sc.post(
                    "/api/v1/events/batch",
                    json={
                        "events": [
                            {
                                "event_id": str(uuid.uuid4()),
                                "event_type": "giftcard_redeem",
                                "store_id": fail_store,
                                "terminal_id": "T1",
                                "occurred_at": (exp - timedelta(minutes=1)).isoformat(),
                                "payload": {"card_id": cid, "amount_minor": 500, "mode": "offline", "lease_id": lid, "lease_seq": 2},
                            }
                        ]
                    },
                ).json()
                assert r_after["rejected"] == 1 and r_after["items"][0]["reason"] == "RECONCILIATION_DEADLINE_EXCEEDED"
                assert shell.run_tick() is True
                q_gc = sc.get(f"/api/v1/giftcards/{cid}").json()
                assert q_gc["current_balance_minor"] == 1500 and q_gc["total_active_lease_allowance_minor"] == 0
            outcomes.append(
                FailureScenarioOutcome(
                    name="lease_expiry_vs_redemption_sync",
                    passed=True,
                    detail="Exact reconciliation_deadline accepted (500); +1s rejected & released cleanly (remaining=0).",
                )
            )
        finally:
            shell.close()
            sim_app.state.engine.dispose()
            with Session(eng) as s:
                s.execute(text("UPDATE simulation_clock SET enabled = false, simulated_now = NULL WHERE id = 1"))
                s.commit()
    except Exception as exc:
        outcomes.append(
            FailureScenarioOutcome(name="lease_expiry_vs_redemption_sync", passed=False, detail=str(exc))
        )

    eng.dispose()
    return outcomes
