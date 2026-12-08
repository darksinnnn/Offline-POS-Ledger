"""PostgreSQL concurrency & contention integration tests for M1.3 lock manager."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import Settings
from app.services.lock_manager import (
    LockKey,
    acquire_aggregate_locks,
    acquire_writer_gate_exclusive,
    acquire_writer_gate_shared,
    run_in_tx_with_retry,
)


def test_writer_gate_shared_concurrency_and_exclusive_barrier(
    migrated_engine: Engine,
) -> None:
    SessionLocal = sessionmaker(bind=migrated_engine, class_=Session, autoflush=False, expire_on_commit=False)

    both_shared_entered = threading.Barrier(2, timeout=5)
    release_shared = threading.Event()
    exclusive_acquired = threading.Event()

    def shared_writer() -> None:
        with SessionLocal() as sess:
            acquire_writer_gate_shared(sess)
            both_shared_entered.wait()
            assert not exclusive_acquired.is_set()
            release_shared.wait(timeout=5)
            sess.commit()

    def exclusive_rebuilder() -> None:
        with SessionLocal() as sess:
            acquire_writer_gate_exclusive(sess)
            exclusive_acquired.set()
            sess.commit()

    t1 = threading.Thread(target=shared_writer)
    t2 = threading.Thread(target=shared_writer)
    t1.start()
    t2.start()
    # Wait slightly so both shared writers hold FOR SHARE, then start exclusive rebuild
    time.sleep(0.15)
    t_excl = threading.Thread(target=exclusive_rebuilder)
    t_excl.start()

    time.sleep(0.15)
    assert not exclusive_acquired.is_set(), "Exclusive writer_gate must wait for active shared writers"
    release_shared.set()

    t1.join(timeout=5)
    t2.join(timeout=5)
    t_excl.join(timeout=5)
    assert exclusive_acquired.is_set()


def test_canonical_lock_order_avoids_deadlock_under_opposite_input_orders(
    migrated_engine: Engine,
) -> None:
    SessionLocal = sessionmaker(bind=migrated_engine, class_=Session, autoflush=False, expire_on_commit=False)
    settings = Settings(_env_file=None, tx_retry_max_attempts=3)

    keys_a = [
        LockKey("loyalty", "acc-z"),
        LockKey("sale_ref", "sale-a"),
        LockKey("store", "STORE-UTC"),
    ]
    keys_b = [
        LockKey("store", "STORE-UTC"),
        LockKey("sale_ref", "sale-a"),
        LockKey("loyalty", "acc-z"),
    ]

    def worker(keys: list[LockKey]) -> list[LockKey]:
        def op(session: Session) -> list[LockKey]:
            acquire_writer_gate_shared(session)
            locked = acquire_aggregate_locks(session, keys)
            time.sleep(0.02)
            return locked

        return run_in_tx_with_retry(SessionLocal, op, settings=settings)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(worker, keys_a if i % 2 == 0 else keys_b) for i in range(12)]
        results = [f.result(timeout=10) for f in futures]

    expected = [
        LockKey("sale_ref", "sale-a"),
        LockKey("store", "STORE-UTC"),
        LockKey("loyalty", "acc-z"),
    ]
    assert all(res == expected for res in results)


def test_real_postgresql_deadlock_40p01_retried_cleanly(
    migrated_engine: Engine,
) -> None:
    """Create a deliberate ad-hoc lock inversion on two separate raw connections
    to force PostgreSQL SQLSTATE 40P01 and prove run_in_tx_with_retry recovers.
    """
    SessionLocal = sessionmaker(bind=migrated_engine, class_=Session, autoflush=False, expire_on_commit=False)
    settings = Settings(
        _env_file=None,
        tx_retry_max_attempts=4,
        tx_retry_base_delay_ms=10,
        tx_retry_max_delay_ms=50,
    )

    # Ensure both lock rows exist first
    with SessionLocal() as setup_sess:
        acquire_aggregate_locks(
            setup_sess,
            [LockKey("store", "DEADLOCK-S1"), LockKey("store", "DEADLOCK-S2")],
        )
        setup_sess.commit()

    barrier = threading.Barrier(2, timeout=5)
    attempts_per_worker = {"w1": 0, "w2": 0}

    def invert_worker(name: str, first_id: str, second_id: str) -> str:
        def op(session: Session) -> str:
            attempts_per_worker[name] += 1
            session.execute(
                # Deliberately lock one row then wait on barrier to induce 40P01 on attempt 1
                __import__("sqlalchemy").text(
                    "SELECT 1 FROM aggregate_mutexes WHERE aggregate_type = 'store' AND aggregate_id = :id FOR UPDATE"
                ),
                {"id": first_id},
            )
            if attempts_per_worker[name] == 1:
                barrier.wait()
            session.execute(
                __import__("sqlalchemy").text(
                    "SELECT 1 FROM aggregate_mutexes WHERE aggregate_type = 'store' AND aggregate_id = :id FOR UPDATE"
                ),
                {"id": second_id},
            )
            return "committed"

        return run_in_tx_with_retry(SessionLocal, op, settings=settings)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(invert_worker, "w1", "DEADLOCK-S1", "DEADLOCK-S2")
        f2 = pool.submit(invert_worker, "w2", "DEADLOCK-S2", "DEADLOCK-S1")
        r1 = f1.result(timeout=10)
        r2 = f2.result(timeout=10)

    assert r1 == "committed"
    assert r2 == "committed"
    assert max(attempts_per_worker.values()) >= 2, "Expected at least one worker to hit 40P01 and retry"
