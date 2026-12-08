"""Two-replica Docker/Nginx end-to-end verification for M1 batch ingestion."""

from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import httpx
import pytest
from alembic.config import Config as AlembicConfig
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from app.db.models import Store

NGINX_BASE_URL = os.environ.get("E2E_BASE_URL", "http://localhost:8000")
ADMIN_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger",
)


@pytest.fixture(scope="module")
def e2e_store() -> str:
    store_id = f"E2E-STORE-{uuid.uuid4().hex[:8]}"
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    with engine.begin() as conn:
        conn.execute(
            pg_insert(Store)
            .values(store_id=store_id, timezone="UTC", cutoff_minute=120, enabled=True)
            .on_conflict_do_nothing(index_elements=["store_id"])
        )
    engine.dispose()
    return store_id


def test_nginx_routes_to_both_replicas_and_enforces_idempotency_and_conflict(
    e2e_store: str,
) -> None:
    # Verify stack is reachable and migrated to current Alembic head
    expected_head = ScriptDirectory.from_config(AlembicConfig("alembic.ini")).get_current_head()
    seen_replicas = set()
    for _ in range(6):
        r = httpx.get(f"{NGINX_BASE_URL}/health/ready", timeout=5)
        assert r.status_code == 200
        seen_replicas.add(r.headers["X-Replica-Id"])
        assert r.json()["migration_version"] == expected_head
    assert seen_replicas == {"api1", "api2"}

    # Concurrent duplicate submissions across Nginx (reaching both containers)
    shared_eid = uuid.uuid4()
    ts = datetime.now(timezone.utc).isoformat()
    body = {
        "events": [
            {
                "event_id": str(shared_eid),
                "event_type": "sale",
                "store_id": e2e_store,
                "terminal_id": "E2E-T1",
                "occurred_at": ts,
                "payload": {"sale_id": f"E2E-S-{shared_eid}", "amount_minor": 1999},
            }
        ]
    }
    barrier = threading.Barrier(2, timeout=5)

    def send_same() -> dict:
        barrier.wait()
        resp = httpx.post(f"{NGINX_BASE_URL}/api/v1/events/batch", json=body, timeout=10)
        assert resp.status_code == 200
        return resp.json()

    with ThreadPoolExecutor(max_workers=2) as pool:
        r1, r2 = [f.result(timeout=15) for f in (pool.submit(send_same), pool.submit(send_same))]

    assert r1["accepted"] + r2["accepted"] == 1
    assert r1["duplicates"] + r2["duplicates"] == 1

    # Changed payload with same event_id via Nginx -> 409 EVENT_ID_REUSE
    conflict_body = {
        "events": [
            {
                "event_id": str(shared_eid),
                "event_type": "sale",
                "store_id": e2e_store,
                "terminal_id": "E2E-T1",
                "occurred_at": ts,
                "payload": {"sale_id": f"E2E-S-{shared_eid}", "amount_minor": 2000},
            }
        ]
    }
    r_conflict = httpx.post(f"{NGINX_BASE_URL}/api/v1/events/batch", json=conflict_body, timeout=10)
    assert r_conflict.status_code == 409
    assert r_conflict.json()["error"] == "EVENT_ID_REUSE"

    # Lookup via Nginx returns original accepted event
    r_get = httpx.get(f"{NGINX_BASE_URL}/api/v1/events/{shared_eid}", timeout=5)
    assert r_get.status_code == 200
    assert r_get.json()["status"] == "ACCEPTED"
    assert r_get.json()["store_seq"] == 1

    # Confirm runtime role restriction on live DB
    engine = create_engine(ADMIN_DB_URL, pool_pre_ping=True, future=True)
    try:
        with engine.connect() as conn:
            privs = conn.execute(
                text(
                    "SELECT has_table_privilege('ledger_runtime', 'event_log', 'UPDATE'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'DELETE'), "
                    "has_table_privilege('ledger_runtime', 'event_log', 'TRUNCATE')"
                )
            ).one()
            assert tuple(privs) == (False, False, False)
    finally:
        engine.dispose()
