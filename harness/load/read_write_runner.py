"""50+ RPS store-day totals reader + concurrent atomic batch writer verification."""

from __future__ import annotations

import math
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import httpx

from harness.oracle.ledger_oracle import IndependentLedgerOracle


@dataclass(frozen=True, slots=True)
class ReadWriteLoadResult:
    duration_seconds: float
    total_read_requests: int
    successful_reads: int
    error_count: int
    partial_visibility_violations: int
    achieved_rps: float
    p50_ms: float
    p95_ms: float
    max_ms: float
    sentinel_batches_committed: int
    sentinel_expected_net_minor: int
    sentinel_observed_final_net_minor: int
    replicas_observed: list[str]


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * (pct / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(sorted_vals[int(k)], 3)
    return round(sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f), 3)


def run_sustained_read_write_verification(
    *,
    base_url: str,
    target_store_id: str,
    target_business_date: date,
    event_occurred_at: datetime,
    target_rps: int = 55,
    duration_seconds: float = 12.0,
    reader_threads: int = 6,
) -> tuple[ReadWriteLoadResult, list[tuple[dict, datetime]]]:
    """Sustain >=50 RPS GET /totals reads while concurrently committing multi-sale sentinel batches.

    Every sentinel batch inserts 4 sales of 1,000 minor units in one transaction (+4,000 total).
    Readers check on every response that net_total_minor is strictly congruent modulo 4,000
    (added on top of pre_existing_net) and satisfies gross - returns - voids + adj == net,
    proving zero partial-batch visibility.
    """
    # Capture pre-load baseline on target store/date
    pre_resp = httpx.get(
        f"{base_url}/api/v1/stores/{target_store_id}/totals",
        params={"business_date": target_business_date.isoformat()},
        timeout=5.0,
    )
    if pre_resp.status_code != 200:
        raise RuntimeError(f"Failed pre-load totals read: {pre_resp.status_code} {pre_resp.text}")
    baseline_net = int(pre_resp.json()["net_total_minor"])

    sentinel_unit = 1000
    items_per_sentinel = 4
    quantum = sentinel_unit * items_per_sentinel  # 4000

    stop_event = threading.Event()
    latencies: list[float] = []
    lat_lock = threading.Lock()
    replicas: set[str] = set()
    err_count = 0
    partial_violations = 0
    total_reads = 0
    success_reads = 0
    per_worker_interval = reader_threads / max(1, target_rps)

    def reader_worker(worker_id: int) -> None:
        nonlocal err_count, partial_violations, total_reads, success_reads
        next_tick = time.perf_counter() + (worker_id * (per_worker_interval / reader_threads))
        with httpx.Client(base_url=base_url, timeout=5.0) as client:
            while not stop_event.is_set():
                now = time.perf_counter()
                if now < next_tick:
                    time.sleep(min(0.01, next_tick - now))
                    continue
                next_tick += per_worker_interval
                t0 = time.perf_counter()
                try:
                    r = client.get(
                        f"/api/v1/stores/{target_store_id}/totals",
                        params={"business_date": target_business_date.isoformat()},
                    )
                    ms = (time.perf_counter() - t0) * 1000.0
                    with lat_lock:
                        total_reads += 1
                        if r.status_code != 200:
                            err_count += 1
                            continue
                        body = r.json()
                        replicas.add(r.headers.get("X-Replica-Id", "unknown"))
                        formula_net = (
                            int(body["gross_sales_minor"])
                            - int(body["returns_minor"])
                            - int(body["voids_minor"])
                            + int(body["adjustments_minor"])
                        )
                        delta = int(body["net_total_minor"]) - baseline_net
                        if int(body["net_total_minor"]) != formula_net or (delta % quantum != 0) or delta < 0:
                            partial_violations += 1
                        success_reads += 1
                        latencies.append(ms)
                except Exception:
                    with lat_lock:
                        total_reads += 1
                        err_count += 1

    sentinel_batches = 0
    writer_events_to_record: list[tuple[dict, datetime]] = []

    def sentinel_writer() -> None:
        nonlocal sentinel_batches
        tag = uuid.uuid4().hex[:6]
        with httpx.Client(base_url=base_url, timeout=30.0) as client:
            batch_idx = 0
            while not stop_event.is_set():
                evs = [
                    {
                        "event_id": str(uuid.uuid4()),
                        "event_type": "sale",
                        "store_id": target_store_id,
                        "terminal_id": f"T{(i % 3) + 1}",
                        "occurred_at": (event_occurred_at + timedelta(seconds=batch_idx * 10 + i)).isoformat(),
                        "payload": {
                            "sale_id": f"H-SENT-{tag}-{batch_idx:04d}-{i}",
                            "amount_minor": sentinel_unit,
                        },
                    }
                    for i in range(items_per_sentinel)
                ]
                r = client.post("/api/v1/events/batch", json={"events": evs})
                if r.status_code != 200 or r.json()["accepted"] != items_per_sentinel:
                    raise RuntimeError(f"Sentinel batch failed: {r.status_code} {r.text}")
                dec_ts = datetime.now(timezone.utc)
                for ev in evs:
                    writer_events_to_record.append((ev, dec_ts))
                sentinel_batches += 1
                batch_idx += 1
                time.sleep(0.15)

    start_wall = time.perf_counter()
    with ThreadPoolExecutor(max_workers=reader_threads + 1) as pool:
        r_futs = [pool.submit(reader_worker, wid) for wid in range(reader_threads)]
        w_fut = pool.submit(sentinel_writer)
        time.sleep(duration_seconds)
        stop_event.set()
        for f in r_futs:
            f.result(timeout=15)
        w_fut.result(timeout=35)
    elapsed = time.perf_counter() - start_wall

    post_resp = httpx.get(
        f"{base_url}/api/v1/stores/{target_store_id}/totals",
        params={"business_date": target_business_date.isoformat()},
        timeout=5.0,
    ).json()
    expected_final_net = baseline_net + sentinel_batches * quantum

    sorted_lats = sorted(latencies)
    achieved_rps = round(success_reads / elapsed, 2) if elapsed > 0 else 0.0

    return (
        ReadWriteLoadResult(
            duration_seconds=round(elapsed, 3),
            total_read_requests=total_reads,
            successful_reads=success_reads,
            error_count=err_count,
            partial_visibility_violations=partial_violations,
            achieved_rps=achieved_rps,
            p50_ms=round(statistics.median(sorted_lats), 3) if sorted_lats else 0.0,
            p95_ms=_percentile(sorted_lats, 95.0),
            max_ms=round(sorted_lats[-1], 3) if sorted_lats else 0.0,
            sentinel_batches_committed=sentinel_batches,
            sentinel_expected_net_minor=expected_final_net,
            sentinel_observed_final_net_minor=int(post_resp["net_total_minor"]),
            replicas_observed=sorted(replicas),
        ),
        writer_events_to_record,
    )
