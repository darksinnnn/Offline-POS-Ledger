"""Unit tests for M0.3 clock contract and harness clock controller guards."""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from app.core.clock import _PRODUCTION_CLOCK_SQL, _SIMULATION_CLOCK_SQL, ClockPair, capture_clock_pair
from app.core.config import Settings
from app.core.errors import ClockConfigurationError, ClockMonotonicityError
from app.main import app
from harness.clock_control import (
    advance_simulation_clock,
    advance_simulation_clock_by,
    initialize_simulation_clock,
)


def test_clock_queries_use_clock_timestamp_and_never_now() -> None:
    for stmt in (_PRODUCTION_CLOCK_SQL, _SIMULATION_CLOCK_SQL):
        sql = stmt.text.upper()
        assert "CLOCK_TIMESTAMP()" in sql
        assert "NOW()" not in sql
        assert "CURRENT_TIMESTAMP" not in sql


def test_clock_pair_is_immutable() -> None:
    now = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)
    pair = ClockPair(received_at=now, decision_at=now)
    with pytest.raises(AttributeError):
        pair.decision_at = now + timedelta(seconds=1)  # type: ignore[misc]


def test_clock_control_rejects_naive_datetimes_and_negative_delta() -> None:
    dummy_session = MagicMock()
    naive = datetime(2026, 12, 8, 12, 0, 0)

    with pytest.raises(ValueError, match="timezone-aware"):
        initialize_simulation_clock(dummy_session, naive)

    with pytest.raises(ValueError, match="timezone-aware"):
        advance_simulation_clock(dummy_session, naive)

    with pytest.raises(ClockMonotonicityError, match="Backward"):
        advance_simulation_clock_by(dummy_session, timedelta(seconds=-1))


def test_capture_clock_pair_rejects_simulation_outside_test_profile() -> None:
    dummy_session = MagicMock()
    # Construct settings bypassing model_validator to verify defense-in-depth inside clock.py
    bad_settings = Settings.model_construct(
        app_simulation_mode=True,
        deployment_profile="production",
    )
    with pytest.raises(ClockConfigurationError, match="deployment_profile"):
        capture_clock_pair(dummy_session, settings=bad_settings)


def test_no_public_clock_control_http_route_exists() -> None:
    paths = set(app.openapi()["paths"].keys())
    for route in app.routes:
        path = getattr(route, "path", None)
        if path:
            paths.add(path)
        nested = getattr(getattr(route, "router", None), "routes", ())
        for subroute in nested:
            subpath = getattr(subroute, "path", None)
            if subpath:
                paths.add(subpath)
    assert not any("clock" in path.lower() for path in paths)
