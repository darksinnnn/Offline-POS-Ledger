"""Unit tests for M0.1 Python 3.12 runtime, dependencies, and FastAPI skeleton."""

import sys

import alembic
import fastapi
import psycopg
import pydantic
import sqlalchemy
from fastapi import FastAPI

from app.core.config import Settings
from app.main import app, create_app


def test_python_runtime_is_3_12() -> None:
    assert sys.version_info[:2] == (3, 12)


def test_pinned_core_dependencies_importable() -> None:
    assert sqlalchemy.__version__.startswith("2.")
    assert psycopg.__version__.startswith("3.")
    assert pydantic.__version__.startswith("2.")
    assert fastapi.__version__
    assert alembic.__version__


def test_create_app_initializes_fastapi_without_placeholder_business_routes() -> None:
    custom_settings = Settings(_env_file=None, replica_id="api-test")
    application = create_app(settings=custom_settings)
    assert isinstance(application, FastAPI)
    assert application.title == "Offline POS Ledger"
    assert application.state.settings.app_name == "Offline POS Ledger"
    assert application.state.settings.replica_id == "api-test"
    paths = set(application.openapi()["paths"].keys())
    for route in application.routes:
        path = getattr(route, "path", None)
        if path:
            paths.add(path)
    assert "/health/live" in paths
    assert "/health/ready" in paths
    assert "/api/v1/events/batch" in paths
    assert "/api/v1/events/{event_id}" in paths
    assert "/api/v1/admin/rebuild" not in paths
    assert "/clock" not in paths
    assert isinstance(app, FastAPI)
