"""Unit tests for M1.3 canonical lock ordering and bounded 40P01/40001 retry logic."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest
from sqlalchemy.exc import IntegrityError, OperationalError

from app.core.config import Settings
from app.core.errors import EventIdReuseError, RetryExhaustedError
from app.services.lock_manager import LockKey, run_in_tx_with_retry, sort_and_dedupe_lock_keys


class _FakePgError(Exception):
    def __init__(self, sqlstate: str) -> None:
        super().__init__(f"pg error {sqlstate}")
        self.sqlstate = sqlstate


def test_canonical_lock_order_sorts_by_hierarchy_then_id() -> None:
    keys = [
        LockKey("loyalty", "acc-2"),
        LockKey("store", "STORE-UTC"),
        LockKey("giftcard", "card-1"),
        LockKey("sale_ref", "sale-b"),
        LockKey("sale_ref", "sale-a"),
        LockKey("store", "STORE-BLR"),
        LockKey("sale_ref", "sale-a"),  # duplicate
    ]
    ordered = sort_and_dedupe_lock_keys(keys)
    assert ordered == [
        LockKey("sale_ref", "sale-a"),
        LockKey("sale_ref", "sale-b"),
        LockKey("store", "STORE-BLR"),
        LockKey("store", "STORE-UTC"),
        LockKey("giftcard", "card-1"),
        LockKey("loyalty", "acc-2"),
    ]


@pytest.mark.parametrize("sqlstate", ["40P01", "40001"])
def test_run_in_tx_with_retry_retries_deadlock_and_serialization_then_succeeds(
    sqlstate: str,
) -> None:
    settings = Settings(_env_file=None, tx_retry_max_attempts=3, tx_retry_base_delay_ms=1, tx_retry_max_delay_ms=5)
    sessions = [MagicMock(), MagicMock()]
    factory = MagicMock(side_effect=sessions)
    attempts = 0
    sleeps: list[float] = []

    def op(session):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OperationalError("SELECT 1", {}, _FakePgError(sqlstate))
        return "ok"

    result = run_in_tx_with_retry(factory, op, settings=settings, sleep_fn=sleeps.append)
    assert result == "ok"
    assert attempts == 2
    assert len(sleeps) == 1
    sessions[0].rollback.assert_called_once()
    sessions[0].close.assert_called_once()
    sessions[1].commit.assert_called_once()
    sessions[1].close.assert_called_once()


def test_run_in_tx_with_retry_exhausts_bounded_attempts_and_raises_retry_exhausted() -> None:
    settings = Settings(_env_file=None, tx_retry_max_attempts=3, tx_retry_base_delay_ms=1, tx_retry_max_delay_ms=5)
    sessions = [MagicMock(), MagicMock(), MagicMock()]
    factory = MagicMock(side_effect=sessions)
    sleeps: list[float] = []

    def always_deadlock(session):
        raise OperationalError("SELECT 1", {}, _FakePgError("40P01"))

    with pytest.raises(RetryExhaustedError, match="40P01"):
        run_in_tx_with_retry(factory, always_deadlock, settings=settings, sleep_fn=sleeps.append)

    assert len(sleeps) == 2
    for sess in sessions:
        sess.rollback.assert_called_once()
        sess.close.assert_called_once()


@pytest.mark.parametrize(
    "exc",
    [
        EventIdReuseError("conflict"),
        IntegrityError("INSERT", {}, _FakePgError("23505")),
    ],
)
def test_run_in_tx_with_retry_never_retries_non_retryable_errors(exc: Exception) -> None:
    settings = Settings(_env_file=None, tx_retry_max_attempts=3)
    sess = MagicMock()
    factory = MagicMock(return_value=sess)
    attempts = 0

    def op(session):
        nonlocal attempts
        attempts += 1
        raise exc

    with pytest.raises(type(exc)):
        run_in_tx_with_retry(factory, op, settings=settings)

    assert attempts == 1
    sess.rollback.assert_called_once()
    sess.close.assert_called_once()
