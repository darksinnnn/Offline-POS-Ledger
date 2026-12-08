"""Two-replica Docker/Nginx end-to-end verification for M4 Loyalty Ledger."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.db.models import Store

NGINX_BASE_URL = os.environ.get("E2E_BASE_URL", "http://localhost:8000")
ADMIN_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger",
)


@pytest.fixture(scope="module")
def m4_e2e_stores() -> list[str]:
    suffix = uuid.uuid4().hex[:6]
    sids = [f"E2E-LOY-S1-{suffix}", f"E2E-LOY-S2-{suffix}"]
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    with engine.begin() as conn:
        conn.execute(
            pg_insert(Store)
            .values([{"store_id": s, "timezone": "UTC", "cutoff_minute": 120, "enabled": True} for s in sids])
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
    engine.dispose()
    return sids


def test_m4_loyalty_flow_and_concurrency_via_nginx(m4_e2e_stores: list[str]) -> None:
    account_id = f"E2E-ACC-{uuid.uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)

    # 1. Opening balance = 500 (idempotent replay verified)
    r_open = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/loyalty/{account_id}/opening-balance",
        headers={"Idempotency-Key": f"open-{account_id}"},
        json={"points": 500},
        timeout=10,
    )
    assert r_open.status_code == 201
    r_open_dup = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/loyalty/{account_id}/opening-balance",
        headers={"Idempotency-Key": f"open-{account_id}"},
        json={"points": 500},
        timeout=10,
    )
    assert r_open_dup.status_code == 201
    assert r_open_dup.json() == r_open.json()

    # 2. Two stores each burn 300 offline -> balance -100 (NEGATIVE_BALANCE)
    r_burns = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "loyalty_burn",
                    "store_id": m4_e2e_stores[0],
                    "terminal_id": "T1",
                    "occurred_at": now.isoformat(),
                    "payload": {"account_id": account_id, "points": 300, "mode": "offline"},
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "loyalty_burn",
                    "store_id": m4_e2e_stores[1],
                    "terminal_id": "T1",
                    "occurred_at": now.isoformat(),
                    "payload": {"account_id": account_id, "points": 300, "mode": "offline"},
                },
            ]
        },
        timeout=10,
    )
    assert r_burns.status_code == 200
    assert r_burns.json()["accepted"] == 2
    assert r_burns.json()["flagged"] == 1

    # 3. Online burn blocked while balance is negative
    r_blocked = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/loyalty/{account_id}/burn-online",
        headers={"Idempotency-Key": f"blk-{account_id}"},
        json={"points": 10},
        timeout=10,
    )
    assert r_blocked.status_code == 409
    assert r_blocked.json()["error"] == "NEGATIVE_BALANCE_BLOCKED"

    # 4. Earn 300 on store 1 -> balance becomes 200 (ACTIVE); concurrent 150-pt online burns allow only 1
    r_earn = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "loyalty_earn",
                    "store_id": m4_e2e_stores[0],
                    "terminal_id": "T1",
                    "occurred_at": now.isoformat(),
                    "payload": {"account_id": account_id, "points": 300},
                }
            ]
        },
        timeout=10,
    )
    assert r_earn.status_code == 200 and r_earn.json()["accepted"] == 1

    barrier = threading.Barrier(2, timeout=5)

    def burn_online_150(idx: int) -> int:
        barrier.wait()
        return httpx.post(
            f"{NGINX_BASE_URL}/api/v1/loyalty/{account_id}/burn-online",
            headers={"Idempotency-Key": f"on-{account_id}-{idx}"},
            json={"points": 150, "store_id": m4_e2e_stores[1], "terminal_id": "T2"},
            timeout=10,
        ).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        codes = sorted(f.result(timeout=15) for f in (pool.submit(burn_online_150, 1), pool.submit(burn_online_150, 2)))
    assert codes == [200, 409]

    # 5. Query across both Nginx replicas
    seen = set()
    for _ in range(4):
        q = httpx.get(f"{NGINX_BASE_URL}/api/v1/loyalty/{account_id}", timeout=5)
        assert q.status_code == 200
        seen.add(q.headers["X-Replica-Id"])
        body = q.json()
        assert body["opening_balance_points"] == 500
        assert body["total_earned_points"] == 300
        assert body["total_burned_points"] == 750
        assert body["current_balance_points"] == 50
        assert body["status"] == "ACTIVE"
        assert body["debt_points"] == 0
    assert seen == {"api1", "api2"}
