"""Two-replica Docker/Nginx end-to-end verification for M3 gift cards."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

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
def m3_e2e_stores() -> list[str]:
    suffix = uuid.uuid4().hex[:6]
    sids = [f"E2E-GC-S1-{suffix}", f"E2E-GC-S2-{suffix}"]
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    with engine.begin() as conn:
        conn.execute(
            pg_insert(Store)
            .values([{"store_id": s, "timezone": "UTC", "cutoff_minute": 120, "enabled": True} for s in sids])
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
    engine.dispose()
    return sids


def test_m3_giftcard_flow_and_concurrency_via_nginx(m3_e2e_stores: list[str]) -> None:
    card_id = f"E2E-GC-{uuid.uuid4().hex[:8]}"
    now = datetime.now(timezone.utc)
    exp = now + timedelta(hours=6)

    # 1. Load 3000 with Emax=2000, A_store_max=2500
    r_load = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/giftcards/{card_id}/load",
        headers={"Idempotency-Key": f"load-{card_id}"},
        json={"amount_minor": 3000, "max_exposure_minor": 2000, "max_store_allowance_minor": 2500},
        timeout=10,
    )
    assert r_load.status_code == 201

    # 2. Issue one offline lease of 2000 -> online spendable becomes 1000
    lease_id = f"E2E-L1-{card_id}"
    r_lease = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/giftcards/{card_id}/leases",
        headers={"Idempotency-Key": f"lease-{card_id}"},
        json={
            "lease_id": lease_id,
            "store_id": m3_e2e_stores[0],
            "terminal_id": "T1",
            "allowance_minor": 2000,
            "expires_at": exp.isoformat(),
        },
        timeout=10,
    )
    assert r_lease.status_code == 201
    assert r_lease.json()["spendable_online_minor"] == 1000

    # 3. Concurrent online redemptions of 600 each via Nginx -> only 1 succeeds (600 <= 1000; 1200 > 1000)
    barrier = threading.Barrier(2, timeout=5)

    def redeem_600(idx: int) -> int:
        barrier.wait()
        return httpx.post(
            f"{NGINX_BASE_URL}/api/v1/giftcards/{card_id}/redeem-online",
            headers={"Idempotency-Key": f"on-{card_id}-{idx}"},
            json={"amount_minor": 600},
            timeout=10,
        ).status_code

    with ThreadPoolExecutor(max_workers=2) as pool:
        codes = sorted(f.result(timeout=15) for f in (pool.submit(redeem_600, 1), pool.submit(redeem_600, 2)))
    assert codes == [200, 409]

    # 4. Offline sync 2000 -> balance becomes 3000 - 600 - 2000 = 400
    r_sync = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "giftcard_redeem",
                    "store_id": m3_e2e_stores[0],
                    "terminal_id": "T1",
                    "occurred_at": r_lease.json()["issued_at"],
                    "payload": {
                        "card_id": card_id,
                        "amount_minor": 2000,
                        "mode": "offline",
                        "lease_id": lease_id,
                        "terminal_seq": 1,
                    },
                }
            ]
        },
        timeout=10,
    )
    assert r_sync.status_code == 200
    assert r_sync.json()["accepted"] == 1

    # 5. Query card via Nginx across both replicas
    seen = set()
    for _ in range(4):
        q = httpx.get(f"{NGINX_BASE_URL}/api/v1/giftcards/{card_id}", timeout=5)
        assert q.status_code == 200
        seen.add(q.headers["X-Replica-Id"])
        body = q.json()
        assert body["current_balance_minor"] == 400
        assert body["spendable_online_minor"] == 400
        assert body["total_active_lease_allowance_minor"] == 0
    assert seen == {"api1", "api2"}
