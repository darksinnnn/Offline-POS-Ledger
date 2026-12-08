# Offline POS Ledger

Central ledger service for an offline-first retail POS system built with Python 3.12, FastAPI, synchronous SQLAlchemy 2.x, `psycopg` 3, Alembic, and PostgreSQL.

## Local Development Setup

```bash
python -m venv .venv
pip install -e ".[dev]"
```

Run unit tests:

```bash
pytest -q tests/unit
```
