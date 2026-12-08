"""Simulated 20-store outage buffering and recovery uploader."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import httpx

from harness.generators.workload import OutageIncidentSpec
from harness.oracle.ledger_oracle import IndependentLedgerOracle


@dataclass(frozen=True, slots=True)
class OutageRecoveryResult:
    outage_index: int
    store_id: str
    buffered_unique: int
    duplicates_submitted: int
    late_events_count: int
    accepted: int
    duplicates_observed: int
    rejected: int
    pending: int
    flagged: int
    replicas_used: list[str]
    duration_ms: float
    recovered: bool


def execute_outage_recoveries(
    *,
    base_url: str,
    outages: list[OutageIncidentSpec],
    oracle: IndependentLedgerOracle,
    max_workers: int = 4,
) -> list[OutageRecoveryResult]:
    """Upload buffered, shuffled, duplicate-injected outage batches across all 20 stores."""

    def recover_one(spec: OutageIncidentSpec) -> tuple[OutageRecoveryResult, list[tuple[dict[str, Any], datetime]]]:
        t_start = time.perf_counter()
        accepted = 0
        dups = 0
        rejected = 0
        pending = 0
        flagged = 0
        replicas: set[str] = set()
        oracle_feed: list[tuple[dict[str, Any], datetime]] = []

        with httpx.Client(base_url=base_url, timeout=30.0) as client:
            for batch in spec.shuffled_batches:
                r = client.post("/api/v1/events/batch", json={"events": batch})
                if r.status_code != 200:
                    raise RuntimeError(
                        f"Outage recovery HTTP {r.status_code} for {spec.store_id}: {r.text[:300]}"
                    )
                dec_ts = datetime.now(timezone.utc)
                rep = r.headers.get("X-Replica-Id", "unknown")
                replicas.add(rep)
                body = r.json()
                accepted += int(body["accepted"])
                dups += int(body["duplicates"])
                rejected += int(body["rejected"])
                pending += int(body["pending"])
                flagged += int(body["flagged"])
                for ev in batch:
                    oracle_feed.append((ev, dec_ts))

        elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
        res = OutageRecoveryResult(
            outage_index=spec.outage_index,
            store_id=spec.store_id,
            buffered_unique=spec.unique_count,
            duplicates_submitted=spec.duplicate_count,
            late_events_count=spec.late_count,
            accepted=accepted,
            duplicates_observed=dups,
            rejected=rejected,
            pending=pending,
            flagged=flagged,
            replicas_used=sorted(replicas),
            duration_ms=elapsed_ms,
            recovered=True,
        )
        return res, oracle_feed

    results: list[OutageRecoveryResult] = []
    # Process disjoint store outages concurrently, feeding oracle sequentially per store's feed
    all_feeds: list[tuple[int, OutageRecoveryResult, list[tuple[dict[str, Any], datetime]]]] = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futs = [(spec.outage_index, pool.submit(recover_one, spec)) for spec in outages]
        for idx, fut in futs:
            res, feed = fut.result(timeout=120)
            all_feeds.append((idx, res, feed))

    all_feeds.sort(key=lambda item: item[0])
    for _, res, feed in all_feeds:
        for ev, dec_ts in feed:
            oracle.apply_batch_event(ev, decision_at=dec_ts)
        results.append(res)

    return results
