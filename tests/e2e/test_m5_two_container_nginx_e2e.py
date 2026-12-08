"""Two-replica Docker/Nginx end-to-end verification for M5 Atomic Shadow Rebuild."""

from __future__ import annotations

import os
import uuid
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
def m5_e2e_store() -> str:
    store_id = f"E2E-M5-{uuid.uuid4().hex[:6]}"
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    with engine.begin() as conn:
        conn.execute(
            pg_insert(Store)
            .values(store_id=store_id, timezone="UTC", cutoff_minute=120, enabled=True)
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
    engine.dispose()
    return store_id


def test_m5_rebuild_and_sha256_parity_via_nginx(m5_e2e_store: str) -> None:
    suffix = uuid.uuid4().hex[:6]
    now = datetime.now(timezone.utc)
    card_id = f"E2E-M5-GC-{suffix}"
    acc_id = f"E2E-M5-LOY-{suffix}"

    # 1. Seed mixed sales, giftcard, and loyalty traffic across Nginx
    r_sale = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "sale",
                    "store_id": m5_e2e_store,
                    "terminal_id": "T1",
                    "occurred_at": (now - timedelta(minutes=10)).isoformat(),
                    "payload": {"sale_id": f"E2E-M5-S-{suffix}", "amount_minor": 2400},
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "return",
                    "store_id": m5_e2e_store,
                    "terminal_id": "T1",
                    "occurred_at": (now - timedelta(minutes=5)).isoformat(),
                    "payload": {"return_id": f"E2E-M5-R-{suffix}", "original_sale_id": f"E2E-M5-S-{suffix}", "amount_minor": 400},
                },
            ]
        },
        timeout=10,
    )
    assert r_sale.status_code == 200 and r_sale.json()["accepted"] == 2

    assert (
        httpx.post(
            f"{NGINX_BASE_URL}/api/v1/giftcards/{card_id}/load",
            headers={"Idempotency-Key": f"e2e-gc-{suffix}"},
            json={"amount_minor": 1000, "max_exposure_minor": 500, "max_store_allowance_minor": 500},
            timeout=10,
        ).status_code
        == 201
    )
    assert (
        httpx.post(
            f"{NGINX_BASE_URL}/api/v1/loyalty/{acc_id}/opening-balance",
            headers={"Idempotency-Key": f"e2e-loy-{suffix}"},
            json={"points": 300},
            timeout=10,
        ).status_code
        == 201
    )

    from app.domain.business_date import derive_business_date

    bdate = derive_business_date(now - timedelta(minutes=10), "UTC", 120).isoformat()
    pre_tot = httpx.get(
        f"{NGINX_BASE_URL}/api/v1/stores/{m5_e2e_store}/totals",
        params={"business_date": bdate},
        timeout=5,
    ).json()

    # 2. Trigger atomic rebuild via Nginx
    r_reb = httpx.post(f"{NGINX_BASE_URL}/api/v1/admin/rebuild", timeout=30)
    assert r_reb.status_code == 200
    reb = r_reb.json()
    assert reb["status"] == "ACTIVE"
    assert reb["hashes_match"] is True
    assert reb["previous_sha256"] == reb["new_sha256"]
    assert reb["new_generation_id"] > reb["previous_generation_id"]
    assert all(reb["validation_results"].values()) is True

    # 3. Verify both Nginx replicas now read the rebuilt generation identically
    seen = set()
    for _ in range(4):
        post_tot = httpx.get(
            f"{NGINX_BASE_URL}/api/v1/stores/{m5_e2e_store}/totals",
            params={"business_date": bdate},
            timeout=5,
        )
        assert post_tot.status_code == 200
        seen.add(post_tot.headers["X-Replica-Id"])
        body = post_tot.json()
        assert body["generation_id"] == reb["new_generation_id"]
        assert body["net_total_minor"] == pre_tot["net_total_minor"] == 2000
    assert seen == {"api1", "api2"}
