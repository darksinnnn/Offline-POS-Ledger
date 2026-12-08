"""Reproducible CLI runner for the M6 Independent Harness."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
import time
import tracemalloc
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from alembic import command
from alembic.config import Config as AlembicConfig
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from harness.checks.invariants import verify_actual_against_oracle
from harness.config import HarnessConfig
from harness.generators.workload import GeneratedWorkload, _derive_bdate, generate_workload
from harness.load.read_write_runner import run_sustained_read_write_verification
from harness.oracle.ledger_oracle import IndependentLedgerOracle
from harness.reports.writer import write_reports
from harness.scenarios.failure_recovery import run_all_failure_scenarios
from harness.scenarios.giftcard_stress import run_40_card_giftcard_stress
from harness.scenarios.loyalty_convergence import run_loyalty_convergence_scenario
from harness.scenarios.outage_simulator import execute_outage_recoveries


def _check_application_readiness(base_url: str, *, timeout_s: float = 30.0) -> set[str]:
    deadline = time.monotonic() + timeout_s
    replicas: set[str] = set()
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{base_url}/health/ready", timeout=3.0)
            if r.status_code == 200:
                rep = r.headers.get("X-Replica-Id", "")
                if rep:
                    replicas.add(rep)
                if len(replicas) >= 2:
                    return replicas
        except Exception:
            pass
        time.sleep(0.5)
    if not replicas:
        raise RuntimeError(f"Application at {base_url} failed /health/ready check within {timeout_s}s")
    return replicas


def _reset_clean_database(admin_db_url: str, base_url: str) -> None:
    """Reset schema cleanly to head and bounce API replicas so pools start clean."""
    root = Path(__file__).resolve().parents[1]
    cfg = AlembicConfig(str(root / "alembic.ini"))
    cfg.set_main_option("script_location", str(root / "migrations"))
    cfg.set_main_option("sqlalchemy.url", admin_db_url)
    command.downgrade(cfg, "base")
    command.upgrade(cfg, "head")
    subprocess.run(
        ["docker", "compose", "restart", "api1", "api2", "nginx"],
        check=True,
        capture_output=True,
        text=True,
    )
    _check_application_readiness(base_url, timeout_s=45.0)


def _upload_worker_queues(
    *,
    base_url: str,
    worker_queues: list[list[list[dict[str, Any]]]],
    oracle: IndependentLedgerOracle,
    retry_attempts: int = 3,
) -> dict[str, Any]:
    """Execute worker batch queues in parallel across Nginx replicas, then merge feeds deterministically."""

    def run_queue(q_idx: int, batches: list[list[dict[str, Any]]]) -> dict[str, Any]:
        acc = dup = pend = rej = flag = 0
        req_count = 0
        failed = 0
        reps: set[str] = set()
        feed: list[tuple[dict[str, Any], datetime]] = []
        with httpx.Client(base_url=base_url, timeout=45.0) as client:
            for batch in batches:
                last_err: Exception | None = None
                for attempt in range(retry_attempts):
                    try:
                        r = client.post("/api/v1/events/batch", json={"events": batch})
                        if r.status_code == 200:
                            dec_ts = datetime.now(timezone.utc)
                            body = r.json()
                            acc += int(body["accepted"])
                            dup += int(body["duplicates"])
                            pend += int(body["pending"])
                            rej += int(body["rejected"])
                            flag += int(body["flagged"])
                            req_count += 1
                            reps.add(r.headers.get("X-Replica-Id", "unknown"))
                            for ev in batch:
                                feed.append((ev, dec_ts))
                            last_err = None
                            break
                        last_err = RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
                    except Exception as exc:
                        last_err = exc
                    time.sleep(0.1 * (attempt + 1))
                if last_err is not None:
                    failed += len(batch)
                    raise last_err
        return {
            "q_idx": q_idx,
            "accepted": acc,
            "duplicates": dup,
            "pending": pend,
            "rejected": rej,
            "flagged": flag,
            "requests": req_count,
            "failed": failed,
            "replicas": sorted(reps),
            "feed": feed,
        }

    per_worker: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=max(1, len(worker_queues))) as pool:
        futs = [pool.submit(run_queue, idx, q) for idx, q in enumerate(worker_queues) if q]
        for fut in futs:
            per_worker.append(fut.result(timeout=1800))

    per_worker.sort(key=lambda item: item["q_idx"])
    totals = {"accepted": 0, "duplicates": 0, "pending": 0, "rejected": 0, "flagged": 0, "requests": 0, "failed": 0}
    all_reps: set[str] = set()
    for w in per_worker:
        for k in totals:
            totals[k] += int(w[k])
        all_reps.update(w["replicas"])
        for ev, dec_ts in w["feed"]:
            oracle.apply_batch_event(ev, decision_at=dec_ts)

    totals["replicas"] = sorted(all_reps)
    return totals


def run_harness(config: HarnessConfig) -> tuple[bool, dict[str, Any]]:
    """Run all M6 scenarios, oracle checks, rebuild parity checks, and save reports."""
    subprocess.run(["docker", "compose", "stop", "scheduler"], check=False, capture_output=True)
    try:
        return _run_harness_inner(config)
    finally:
        subprocess.run(["docker", "compose", "start", "scheduler"], check=False, capture_output=True)


def _run_harness_inner(config: HarnessConfig) -> tuple[bool, dict[str, Any]]:
    t_run_start = time.perf_counter()

    replicas_seen = _check_application_readiness(config.base_url)
    if config.reset_db:
        _reset_clean_database(config.admin_db_url, config.base_url)
        replicas_seen = _check_application_readiness(config.base_url)

    # Probe PostgreSQL clock_timestamp()
    eng = create_engine(config.admin_db_url, pool_pre_ping=True, future=True)
    with Session(eng) as s:
        db_now = s.execute(text("SELECT clock_timestamp()")).scalar_one()

    # Pre-generate placeholder stores/cards metadata to bootstrap HTTP setup cleanly BEFORE timestamping leases
    placeholder_anchor = db_now + timedelta(seconds=5)
    pre_wl: GeneratedWorkload = generate_workload(
        total_events=config.events,
        seed=config.seed,
        anchor_utc=placeholder_anchor,
        lease_issued_floor_utc=db_now,
        batch_size=config.batch_size,
        num_workers=config.write_workers,
    )

    sentinel_store = f"H-SENT-{pre_wl.stores[0].store_id.split('-')[1]}"
    # Insert stores + dedicated sentinel store into DB
    with Session(eng) as s:
        for st in pre_wl.stores:
            s.execute(
                text(
                    "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                    "VALUES (:sid, :tz, :cut, true) ON CONFLICT (store_id) DO NOTHING"
                ),
                {"sid": st.store_id, "tz": st.timezone, "cut": st.cutoff_minute},
            )
        s.execute(
            text(
                "INSERT INTO stores (store_id, timezone, cutoff_minute, enabled) "
                "VALUES (:sid, 'UTC', 120, true) ON CONFLICT (store_id) DO NOTHING"
            ),
            {"sid": sentinel_store},
        )
        s.commit()

    stores_meta = {st.store_id: (st.timezone, st.cutoff_minute) for st in pre_wl.stores}
    stores_meta[sentinel_store] = ("UTC", 120)
    oracle = IndependentLedgerOracle(stores_meta=stores_meta)

    # Initialize gift cards, leases, and loyalty opening balances via Nginx
    max_issued_at = db_now
    with httpx.Client(base_url=config.base_url, timeout=20.0) as client:
        exp_leases = db_now + timedelta(hours=8)

        def setup_gc(gc_spec) -> datetime:
            r1 = client.post(
                f"/api/v1/giftcards/{gc_spec.card_id}/load",
                headers={"Idempotency-Key": f"h-load-{gc_spec.card_id}"},
                json={
                    "amount_minor": gc_spec.initial_balance_minor,
                    "max_exposure_minor": gc_spec.max_exposure_minor,
                    "max_store_allowance_minor": gc_spec.max_store_allowance_minor,
                },
            )
            if r1.status_code != 201:
                raise RuntimeError(f"Setup card load failed: {r1.status_code} {r1.text}")
            r2 = client.post(
                f"/api/v1/giftcards/{gc_spec.card_id}/leases",
                headers={"Idempotency-Key": f"h-lease-{gc_spec.lease_id}"},
                json={
                    "lease_id": gc_spec.lease_id,
                    "store_id": gc_spec.store_id,
                    "terminal_id": gc_spec.terminal_id,
                    "allowance_minor": gc_spec.allowance_minor,
                    "expires_at": exp_leases.isoformat(),
                },
            )
            if r2.status_code != 201:
                raise RuntimeError(f"Setup lease failed: {r2.status_code} {r2.text}")
            return datetime.fromisoformat(r2.json()["issued_at"])

        with ThreadPoolExecutor(max_workers=8) as pool:
            issued_times = [
                f.result(timeout=20)
                for f in [pool.submit(setup_gc, spec) for spec in pre_wl.giftcard_setups]
            ]
        if issued_times:
            max_issued_at = max(issued_times)

        for gc_spec, iss_dt in zip(pre_wl.giftcard_setups, issued_times, strict=True):
            oracle.apply_giftcard_load(
                card_id=gc_spec.card_id,
                amount_minor=gc_spec.initial_balance_minor,
                max_exposure_minor=gc_spec.max_exposure_minor,
                max_store_allowance_minor=gc_spec.max_store_allowance_minor,
            )
            oracle.apply_giftcard_lease(
                lease_id=gc_spec.lease_id,
                card_id=gc_spec.card_id,
                store_id=gc_spec.store_id,
                terminal_id=gc_spec.terminal_id,
                allowance_minor=gc_spec.allowance_minor,
                issued_at=iss_dt,
                expires_at=exp_leases,
            )

        def setup_loy(lspec) -> None:
            r = client.post(
                f"/api/v1/loyalty/{lspec.account_id}/opening-balance",
                headers={"Idempotency-Key": f"h-open-{lspec.account_id}"},
                json={"points": lspec.opening_balance_points},
            )
            if r.status_code != 201:
                raise RuntimeError(f"Setup loyalty failed: {r.status_code} {r.text}")

        with ThreadPoolExecutor(max_workers=8) as pool:
            for fut in [pool.submit(setup_loy, spec) for spec in pre_wl.loyalty_setups]:
                fut.result(timeout=20)
        for spec in pre_wl.loyalty_setups:
            oracle.apply_loyalty_opening_balance(
                account_id=spec.account_id,
                points=spec.opening_balance_points,
            )

    # Capture live server clock after lease issuance so all giftcard_redeem timestamps fall cleanly
    # inside [max_issued_at, now_anchor]
    time.sleep(0.1)
    with Session(eng) as s:
        now_anchor = s.execute(text("SELECT clock_timestamp()")).scalar_one()
    eng.dispose()

    workload = generate_workload(
        total_events=config.events,
        seed=config.seed,
        anchor_utc=now_anchor,
        lease_issued_floor_utc=max_issued_at,
        batch_size=config.batch_size,
        num_workers=config.write_workers,
    )

    # --- Phase A: Wave 1 ingestion ---
    w1_stats = _upload_worker_queues(
        base_url=config.base_url,
        worker_queues=workload.wave1_worker_queues,
        oracle=oracle,
    )

    # --- Phase B: Day closes for all 20 stores on target past date ---
    with httpx.Client(base_url=config.base_url, timeout=15.0) as client:
        for sid, bdate in workload.day_close_targets:
            rc = client.post(f"/api/v1/stores/{sid}/day-close", json={"business_date": bdate.isoformat()})
            if rc.status_code != 200:
                raise RuntimeError(f"Day close failed for {sid}/{bdate}: {rc.status_code} {rc.text}")
            oracle.apply_day_close(sid, bdate)

    # --- Phase C: Wave 2 concurrent ingestion + sustained 50 RPS reader/sentinel load ---
    sentinel_ts = now_anchor - timedelta(minutes=30)
    sentinel_open_date = _derive_bdate(sentinel_ts, "UTC", 120)

    def run_w2() -> dict[str, Any]:
        return _upload_worker_queues(
            base_url=config.base_url,
            worker_queues=workload.wave2_worker_queues,
            oracle=oracle,
        )

    def run_rw() -> tuple[Any, list[tuple[dict, datetime]]]:
        return run_sustained_read_write_verification(
            base_url=config.base_url,
            target_store_id=sentinel_store,
            target_business_date=sentinel_open_date,
            event_occurred_at=sentinel_ts,
            target_rps=max(55, config.read_rps + 5),
            duration_seconds=config.read_duration_seconds,
        )

    with ThreadPoolExecutor(max_workers=2) as par:
        f_w2 = par.submit(run_w2)
        f_rw = par.submit(run_rw)
        w2_stats = f_w2.result(timeout=1800)
        rw_result, sentinel_events = f_rw.result(timeout=120)

    for ev, dec_ts in sentinel_events:
        oracle.apply_batch_event(ev, decision_at=dec_ts)

    # --- Phase D: 20 Simulated Store Outage Recoveries ---
    outage_results = execute_outage_recoveries(
        base_url=config.base_url,
        outages=workload.outages,
        oracle=oracle,
    )

    # --- Phase E: Explicit Cross-Request Duplicate Replay Batches ---
    dup_stats = _upload_worker_queues(
        base_url=config.base_url,
        worker_queues=[workload.replay_duplicate_batches],
        oracle=oracle,
    )

    # Sum exact HTTP ingestion counters across all 100,000 submitted events
    ing_totals = {
        "accepted": w1_stats["accepted"] + w2_stats["accepted"] + sum(o.accepted for o in outage_results) + dup_stats["accepted"],
        "duplicates": w1_stats["duplicates"] + w2_stats["duplicates"] + sum(o.duplicates_observed for o in outage_results) + dup_stats["duplicates"],
        "rejected": w1_stats["rejected"] + w2_stats["rejected"] + sum(o.rejected for o in outage_results) + dup_stats["rejected"],
        "pending": w1_stats["pending"] + w2_stats["pending"] + sum(o.pending for o in outage_results) + dup_stats["pending"],
        "flagged": w1_stats["flagged"] + w2_stats["flagged"] + sum(o.flagged for o in outage_results) + dup_stats["flagged"],
    }
    ing_totals["submitted_sum_check"] = (
        ing_totals["accepted"]
        + ing_totals["duplicates"]
        + ing_totals["rejected"]
        + ing_totals["pending"]
    )
    ing_breakdown = {
        "wave1": {
            "accepted": w1_stats["accepted"],
            "duplicates": w1_stats["duplicates"],
            "rejected": w1_stats["rejected"],
            "pending": w1_stats["pending"],
            "flagged": w1_stats["flagged"],
        },
        "wave2": {
            "accepted": w2_stats["accepted"],
            "duplicates": w2_stats["duplicates"],
            "rejected": w2_stats["rejected"],
            "pending": w2_stats["pending"],
            "flagged": w2_stats["flagged"],
        },
        "outages": {
            "accepted": sum(o.accepted for o in outage_results),
            "duplicates": sum(o.duplicates_observed for o in outage_results),
            "rejected": sum(o.rejected for o in outage_results),
            "pending": sum(o.pending for o in outage_results),
            "flagged": sum(o.flagged for o in outage_results),
        },
        "duplicate_replay": {
            "accepted": dup_stats["accepted"],
            "duplicates": dup_stats["duplicates"],
            "rejected": dup_stats["rejected"],
            "pending": dup_stats["pending"],
            "flagged": dup_stats["flagged"],
        },
    }

    # --- Phase F: Gift Card 40-Card Stress & Loyalty Convergence ---
    gc_stress = run_40_card_giftcard_stress(
        base_url=config.base_url,
        admin_db_url=config.admin_db_url,
        seed=config.seed,
    )
    loyalty_conv = run_loyalty_convergence_scenario(
        base_url=config.base_url,
        admin_db_url=config.admin_db_url,
        oracle=oracle,
        seed=config.seed,
    )

    # --- Phase G: Independent Oracle Verification BEFORE Rebuild ---
    pre_rebuild_oracle = verify_actual_against_oracle(
        admin_db_url=config.admin_db_url,
        oracle=oracle,
    )

    # --- Phase H: Atomic Shadow Rebuild & Repeated SHA-256 Parity ---
    tracemalloc.start()
    reb1_http = httpx.post(f"{config.base_url}/api/v1/admin/rebuild", timeout=600.0)
    _, reb_peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    if reb1_http.status_code != 200:
        raise RuntimeError(f"Rebuild #1 failed: {reb1_http.status_code} {reb1_http.text}")
    reb1 = reb1_http.json()

    post_rebuild_oracle = verify_actual_against_oracle(
        admin_db_url=config.admin_db_url,
        oracle=oracle,
        generation_id=int(reb1["new_generation_id"]),
    )

    reb2_http = httpx.post(f"{config.base_url}/api/v1/admin/rebuild", timeout=600.0)
    if reb2_http.status_code != 200:
        raise RuntimeError(f"Rebuild #2 failed: {reb2_http.status_code} {reb2_http.text}")
    reb2 = reb2_http.json()

    # --- Phase I: Failure and Recovery Scenarios ---
    failure_outcomes = (
        run_all_failure_scenarios(
            base_url=config.base_url,
            admin_db_url=config.admin_db_url,
            runtime_db_url=config.runtime_db_url,
        )
        if config.run_failure_scenarios
        else []
    )

    total_duration_s = round(time.perf_counter() - t_run_start, 2)

    all_passed = (
        pre_rebuild_oracle.all_passed
        and post_rebuild_oracle.all_passed
        and bool(reb1["hashes_match"])
        and bool(reb2["hashes_match"])
        and reb1["new_sha256"] == reb2["new_sha256"]
        and rw_result.error_count == 0
        and rw_result.partial_visibility_violations == 0
        and rw_result.achieved_rps >= float(config.read_rps)
        and rw_result.sentinel_expected_net_minor == rw_result.sentinel_observed_final_net_minor
        and gc_stress.aggregate_reserve_violations == 0
        and gc_stress.store_cap_violations == 0
        and gc_stress.overspend_violations == 0
        and gc_stress.unflagged_overspent_cards == 0
        and gc_stress.premature_lease_releases == 0
        and loyalty_conv.mismatches_against_oracle == 0
        and all(f.passed for f in failure_outcomes)
        and all(o.recovered for o in outage_results)
    )

    summary_payload = {
        "config": {
            "base_url": config.base_url,
            "events": config.events,
            "seed": config.seed,
            "batch_size": config.batch_size,
            "write_workers": config.write_workers,
            "read_rps_target": config.read_rps,
            "read_duration_seconds": config.read_duration_seconds,
            "reset_db": config.reset_db,
        },
        "replicas_verified": sorted(replicas_seen),
        "total_duration_seconds": total_duration_s,
        "workload": {
            "total_submitted_events": workload.total_submitted_events,
            "unique_events_count": workload.unique_events_count,
            "duplicate_events_count": workload.duplicate_events_count,
            "orphan_return_count": workload.orphan_return_count,
            "distribution_by_type": workload.distribution_by_type,
            "percentage_rules": {
                "duplicate_rate": round(workload.duplicate_events_count / workload.total_submitted_events, 4),
                "orphan_return_rate_of_submitted": round(workload.orphan_return_count / workload.total_submitted_events, 4),
            },
        },
        "ingestion_totals": ing_totals,
        "ingestion_breakdown": ing_breakdown,
        "oracle_totals": {
            "submitted_attempts": oracle.submitted_attempts,
            "accepted": oracle.accepted_count,
            "duplicates": oracle.duplicate_count,
            "rejected": oracle.rejected_count,
            "remaining_pending": oracle.pending_count,
            "flagged": oracle.flagged_count,
        },
        "outage_recoveries": outage_results,
        "read_write_load": rw_result,
        "giftcard_stress_40": gc_stress,
        "loyalty_convergence": loyalty_conv,
        "oracle_verification": pre_rebuild_oracle,
        "post_rebuild_oracle_verification": post_rebuild_oracle,
        "rebuild": {
            "rebuild_1": reb1,
            "rebuild_2": reb2,
            "hashes_match": bool(reb1["hashes_match"] and reb2["hashes_match"] and reb1["new_sha256"] == reb2["new_sha256"]),
            "harness_client_peak_kb": round(reb_peak_mem / 1024.0, 2),
        },
        "failure_recovery": failure_outcomes,
        "all_passed": all_passed,
    }

    json_p, out_csv, sum_csv = write_reports(
        config.report_dir,
        seed=config.seed,
        summary_payload=summary_payload,
        outages=outage_results,
    )
    summary_payload["report_files"] = {
        "json": str(json_p),
        "outages_csv": str(out_csv),
        "summary_csv": str(sum_csv),
    }
    return all_passed, summary_payload


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run Offline POS Ledger M6 Verification Harness")
    parser.add_argument("--events", type=int, default=100_000, help="Total submitted batch events (default: 100000)")
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed (default: 42)")
    parser.add_argument("--base-url", default=os.environ.get("E2E_BASE_URL", "http://localhost:8000"))
    parser.add_argument(
        "--admin-db-url",
        default=os.environ.get("TEST_DATABASE_URL", "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger"),
    )
    parser.add_argument(
        "--runtime-db-url",
        default=os.environ.get(
            "RUNTIME_DATABASE_URL",
            "postgresql+psycopg://ledger_runtime:ledger_runtime_dev@localhost:5433/pos_ledger",
        ),
    )
    parser.add_argument("--read-rps", type=int, default=50, help="Minimum sustained read RPS target")
    parser.add_argument("--read-duration", type=float, default=12.0, help="Read/write concurrency duration (seconds)")
    parser.add_argument("--no-reset", action="store_true", help="Do not reset database before running")
    parser.add_argument("--skip-failures", action="store_true", help="Skip destructive failure/recovery suite")
    args = parser.parse_args(argv)

    cfg = HarnessConfig(
        base_url=args.base_url,
        admin_db_url=args.admin_db_url,
        runtime_db_url=args.runtime_db_url,
        events=args.events,
        seed=args.seed,
        read_rps=args.read_rps,
        read_duration_seconds=args.read_duration,
        reset_db=not args.no_reset,
        run_failure_scenarios=not args.skip_failures,
    )

    passed, summary = run_harness(cfg)
    print(f"HARNESS_ALL_PASSED={passed}")
    print(f"EVENTS_SUBMITTED={summary['workload']['total_submitted_events']}")
    print(f"ORACLE_SHA256={summary['oracle_verification'].oracle_sha256}")
    print(f"ACTUAL_SHA256={summary['oracle_verification'].actual_sha256}")
    print(f"REBUILD1_SHA256={summary['rebuild']['rebuild_1']['new_sha256']} duration_ms={summary['rebuild']['rebuild_1']['duration_ms']}")
    print(f"REBUILD2_SHA256={summary['rebuild']['rebuild_2']['new_sha256']} duration_ms={summary['rebuild']['rebuild_2']['duration_ms']}")
    print(f"RW_ACHIEVED_RPS={summary['read_write_load'].achieved_rps} p50={summary['read_write_load'].p50_ms}ms p95={summary['read_write_load'].p95_ms}ms")
    print(f"REPORTS={summary['report_files']}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
