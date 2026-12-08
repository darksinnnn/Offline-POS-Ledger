"""Configuration for the M6 independent harness runner."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class HarnessConfig:
    """Runtime parameters for executing the M6 verification harness."""

    base_url: str = os.environ.get("E2E_BASE_URL", "http://localhost:8000")
    admin_db_url: str = os.environ.get(
        "TEST_DATABASE_URL",
        "postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger",
    )
    runtime_db_url: str = os.environ.get(
        "RUNTIME_DATABASE_URL",
        "postgresql+psycopg://ledger_runtime:ledger_runtime_dev@localhost:5433/pos_ledger",
    )
    events: int = 100_000
    seed: int = 42
    batch_size: int = 200
    write_workers: int = 4
    read_rps: int = 50
    read_duration_seconds: float = 12.0
    reset_db: bool = True
    run_failure_scenarios: bool = True
    report_dir: Path = Path("harness/reports")
