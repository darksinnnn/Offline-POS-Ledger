"""Two-replica Docker/Nginx end-to-end verification for M2 sales, returns, day-close, and totals."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.db.models import Store
from app.domain.business_date import derive_business_date

NGINX_BASE_URL = os.environ.get("E2E_BASE_URL", "http://localhost:8000")
ADMIN_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger",
)


@pytest.fixture(scope="module")
def m2_e2e_store() -> str:
    store_id = f"E2E-M2-{uuid.uuid4().hex[:8]}"
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    with engine.begin() as conn:
        conn.execute(
            pg_insert(Store)
            .values(store_id=store_id, timezone="UTC", cutoff_minute=120, enabled=True)
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
    engine.dispose()
    return store_id


def test_m2_sales_returns_day_close_and_totals_via_nginx(m2_e2e_store: str) -> None:
    now = datetime.now(timezone.utc)
    current_bdate = derive_business_date(now, "UTC", 120)
    past_bdate = current_bdate - timedelta(days=1)

    # 1. Sale + partial return + exact partial + over-return via Nginx
    sale_id = f"E2E-S-{uuid.uuid4().hex[:8]}"
    batch_resp = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "sale",
                    "store_id": m2_e2e_store,
                    "terminal_id": "T1",
                    "occurred_at": now.isoformat(),
                    "payload": {"sale_id": sale_id, "amount_minor": 2500},
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "return",
                    "store_id": m2_e2e_store,
                    "terminal_id": "T2",
                    "occurred_at": now.isoformat(),
                    "payload": {
                        "return_id": f"R1-{sale_id}",
                        "original_sale_id": sale_id,
                        "amount_minor": 700,
                    },
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "return",
                    "store_id": m2_e2e_store,
                    "terminal_id": "T2",
                    "occurred_at": now.isoformat(),
                    "payload": {
                        "return_id": f"R2-{sale_id}",
                        "original_sale_id": sale_id,
                        "amount_minor": 1800,
                    },
                },
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "return",
                    "store_id": m2_e2e_store,
                    "terminal_id": "T2",
                    "occurred_at": now.isoformat(),
                    "payload": {
                        "return_id": f"R3-{sale_id}",
                        "original_sale_id": sale_id,
                        "amount_minor": 100,
                    },
                },
            ]
        },
        timeout=10,
    )
    assert batch_resp.status_code == 200
    bdata = batch_resp.json()
    assert bdata["accepted"] == 3
    assert bdata["rejected"] == 1
    assert bdata["items"][3]["reason"] == "RETURN_EXCEEDS_SALE_AMOUNT"

    # 2. Query totals across both Nginx replicas
    seen = set()
    for _ in range(4):
        tot = httpx.get(
            f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/totals",
            params={"business_date": current_bdate.isoformat()},
            timeout=5,
        )
        assert tot.status_code == 200
        seen.add(tot.headers["X-Replica-Id"])
        tdata = tot.json()
        assert tdata["gross_sales_minor"] == 2500
        assert tdata["returns_minor"] == 2500
        assert tdata["net_total_minor"] == 0
        assert tdata["is_closed"] is False
    assert seen == {"api1", "api2"}

    # 3. Early close rejected in production mode
    early_close = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/day-close",
        json={"business_date": current_bdate.isoformat()},
        timeout=5,
    )
    assert early_close.status_code == 409
    assert early_close.json()["error"] == "DAY_CLOSE_TOO_EARLY"

    # 4. Past-day close idempotent and late event posts as linked adjustment to current_bdate
    c1 = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/day-close",
        json={"business_date": past_bdate.isoformat()},
        timeout=5,
    )
    c2 = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/day-close",
        json={"business_date": past_bdate.isoformat()},
        timeout=5,
    )
    assert c1.status_code == 200 and c2.status_code == 200
    assert c1.json()["is_closed"] is True
    assert c2.json()["already_closed"] is True
    assert c1.json()["close_event_id"] == c2.json()["close_event_id"]

    # Late sale occurred 24h ago (in past_bdate, within 48h window) -> adjustment on current_bdate
    late_occurred = now - timedelta(hours=24)
    late_resp = httpx.post(
        f"{NGINX_BASE_URL}/api/v1/events/batch",
        json={
            "events": [
                {
                    "event_id": str(uuid.uuid4()),
                    "event_type": "sale",
                    "store_id": m2_e2e_store,
                    "terminal_id": "T1",
                    "occurred_at": late_occurred.isoformat(),
                    "payload": {"sale_id": f"LATE-{sale_id}", "amount_minor": 1000},
                }
            ]
        },
        timeout=10,
    )
    assert late_resp.status_code == 200 and late_resp.json()["accepted"] == 1

    past_totals = httpx.get(
        f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/totals",
        params={"business_date": past_bdate.isoformat()},
        timeout=5,
    ).json()
    assert past_totals["is_closed"] is True
    assert past_totals["net_total_minor"] == 0

    curr_totals = httpx.get(
        f"{NGINX_BASE_URL}/api/v1/stores/{m2_e2e_store}/totals",
        params={"business_date": current_bdate.isoformat()},
        timeout=5,
    ).json()
    assert curr_totals["adjustments_minor"] == 1000
    assert curr_totals["net_total_minor"] == 1000
    assert len(curr_totals["adjustments"]) == 1
    assert curr_totals["adjustments"][0]["economic_business_date"] == past_bdate.isoformat()
    assert curr_totals["adjustments"][0]["posting_business_date"] == current_bdate.isoformat()
