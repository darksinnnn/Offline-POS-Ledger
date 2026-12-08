# Offline POS Ledger

Central retail financial ledger backend for **offline-first POS fleets**, built in **Python 3.12**, **FastAPI**, **synchronous SQLAlchemy 2.x**, **`psycopg` 3**, **Alembic**, and **PostgreSQL 18.6** behind a multi-replica **Nginx** reverse proxy.

---

## 1. Project Overview

**Offline POS Ledger** is the authoritative central system of record for a multi-store POS fleet (`300` stores, `2,400` terminals scale target). When store connectivity drops, terminals buffer transactions locally and synchronize batches asynchronously upon reconnection. Every accepted state change is recorded in an append-only PostgreSQL journal (`event_log`) alongside generation-aware projections (`store_day_totals`, `sales`, `gift_cards`, `loyalty_accounts`) verified against an independent reference oracle and deterministic SHA-256 read-model rebuilds.

---

## 2. Problem Being Solved

Offline retail operations break naive HTTP ingestion designs:
- **Retries and duplicate deliveries:** Unreliable networks deliver identical event batches multiple times or reuse an `event_id` with conflicting payloads.
- **Out-of-order arrivals:** Returns and voids frequently arrive before their parent sale (`PENDING_REFERENCE` orphans).
- **Cutoffs and timezones:** Store business days close at `02:00` local IANA time (across DST transitions). Activity arriving after a day seals must never mutate closed totals.
- **Offline gift-card overspend risk:** Multiple disconnected terminals must not over-allocate or double-spend a card beyond configured exposure and per-store caps.
- **Cross-store loyalty skew:** Concurrent earns and offline burns across stores must converge deterministically regardless of network arrival order.

---

## 3. Key Engineering Capabilities

- **Immutable Journal & Exact Idempotency:** Append-only `event_log` protected by PostgreSQL `UPDATE`/`DELETE` triggers and a least-privileged runtime database role (`ledger_runtime`). Same-ID/same-payload deliveries are exact no-ops (`duplicates`); same-ID/different-payload deliveries abort the entire batch cleanly (`HTTP 409`).
- **Transactional Out-of-Order Resolution:** Orphan returns/voids park as `PENDING_REFERENCE` and resolve automatically when their parent sale commits, with voids taking deterministic precedence over partial returns.
- **Timezone-Aware `02:00` Business-Day Engine:** Central derivation from UTC `occurred_at`, store IANA timezone, and DST-safe `fold=0` close arithmetic. Post-close activity posts as linked `ADJUSTMENT` entries onto the earliest open business day.
- **Terminal-Bound Gift-Card Leases & Contiguous Finalization:** Enforces `SUM(remaining_allowance_minor) <= current_balance_minor + max_exposure_minor` and per-store allowance caps. Online redemptions deduct reserved lease capacity; manual lease release requires contiguous `lease_seq` `1..finalized_seq`.
- **Per-Store Loyalty PN-Counter:** Maintains grow-only `earned` (`P[store]`) and `burned` (`N[store]`) per-store components (`balance = opening + SUM(P) - SUM(N)`), guaranteeing order-independent convergence and flagging `NEGATIVE_BALANCE` debt on offline over-burns.
- **Deadlock-Safe Canonical Locking:** Serializes conflicting operations via row-level `aggregate_mutexes` acquired in strict canonical order (`sale_ref` → `store` → `giftcard` → `loyalty`, sorted lexicographically within each type) with bounded retries on PostgreSQL `40P01`/`40001`.
- **Atomic Shadow Projection Rebuild & SHA-256 Parity:** `POST /api/v1/admin/rebuild` acquires exclusive `writer_gate FOR UPDATE`, replays `event_log` in `(store_seq, ledger_seq)` order into a fresh `BUILDING` generation (leaving MVCC readers unblocked on the old generation), verifies 8 SQL cross-checks, compares canonical `store_day_totals` SHA-256, and flips `projection_control.active_generation_id` atomically.

---

## 4. Architecture Overview & Component Flow

```mermaid
flowchart LR
    C[POS Terminals / Harness] --> N[Nginx Reverse Proxy :8000]
    N --> A1[FastAPI Replica 1 :8000]
    N --> A2[FastAPI Replica 2 :8000]
    A1 --> DB[(PostgreSQL 18.6 127.0.0.1:5433)]
    A2 --> DB
    S[Advisory-Locked Scheduler] --> DB
```

1. **Ingress (`nginx`):** Round-robins client traffic across stateless replicas (`api1`, `api2`), exposes `/health/*` and OpenAPI routes, and configures `proxy_read_timeout 600s` (`proxy_next_upstream off`) for `/api/v1/admin/rebuild`.
2. **Database Boot (`migrate`):** Runs `alembic upgrade head` once after PostgreSQL passes health checks, provisioning schema, append-only triggers, and the `ledger_runtime` role. Host access to PostgreSQL binds strictly to `127.0.0.1:${POSTGRES_PORT:-5433}`.
3. **Stateless API Replicas (`api1`, `api2`):** Single-process Uvicorn instances connecting as `ledger_runtime` with bounded pools (`DB_POOL_SIZE=10`, `DB_MAX_OVERFLOW=5`). All business commands append to `event_log` and update generation-scoped projections inside one ACID transaction.
4. **Background Scheduler (`scheduler`):** Single leader via PostgreSQL advisory lock (`scheduler_lock_key`) running periodic due `02:00` day closes and expired gift-card reconciliation releases (`as_of > reconciliation_deadline`).

---

## 5. Technology Stack

| Layer | Technology |
| --- | --- |
| Language & Web API | Python `3.12`, FastAPI `0.165.2`, Pydantic `v2`, Uvicorn `0.56.0` |
| Persistence & Migrations | PostgreSQL `18.6`, synchronous SQLAlchemy `2.1.10`, `psycopg[binary]` `3.3.10`, Alembic `1.20.1` |
| Reverse Proxy & Runtime | Nginx `1.27-alpine`, Docker Engine, Docker Compose v2 |
| Verification | `pytest` `9.2.0`, `hypothesis` `6.170.33`, `httpx` `0.29.0`, independent stdlib-only oracle (`harness/`) |

---

## 6. Prerequisites

- **Docker Engine** (running daemon) and **Docker Compose v2** (`docker compose`)
- **Bash** (`bash`) and **`curl`** (Linux, macOS, WSL2, or Git Bash on Windows)
- **Python 3.12** with `venv` support (only required on the host when running `./run.sh verify` or `./run.sh harness` outside Docker)
- Base container images (`postgres:18.6`, `nginx:1.27-alpine`, `python:3.12-slim`) and Python packages cached or reachable for build

---

## 7. One-Command Startup

Start the complete stack (`db`, `migrate`, `api1`, `api2`, `nginx`, `scheduler`):

```bash
chmod +x run.sh   # if not already executable
./run.sh
```

`./run.sh` creates `.env` from `.env.example` if missing (never overwriting an existing `.env`), validates Compose config, builds and starts containers, waits for PostgreSQL, migrations, both API replicas, and Nginx, verifies `/health/live` and `/health/ready`, and prints evaluator URLs.

Supporting operational commands:

```bash
./run.sh status   # Show container status and live health probes
./run.sh logs     # Tail recent logs across stack services
./run.sh help     # Display command reference
```

---

## 8. API Documentation & Health-Check URLs

With the stack running on `http://localhost:8000`:

- **Swagger UI:** `http://localhost:8000/docs`
- **ReDoc UI:** `http://localhost:8000/redoc`
- **OpenAPI Schema:** `http://localhost:8000/openapi.json`
- **Liveness Probe:** `GET http://localhost:8000/health/live` (returns `replica_id` and `X-Replica-Id` header)
- **Readiness Probe:** `GET http://localhost:8000/health/ready` (verifies DB connectivity, Alembic head, and clock readiness)

Core REST endpoints:

| Method | Path | Responsibility |
| --- | --- | --- |
| `GET` | `/health/live` | Liveness check (`replica_id` and `X-Replica-Id` header) |
| `GET` | `/health/ready` | Database connectivity, Alembic head, and clock readiness |
| `POST` | `/api/v1/events/batch` | Atomic batch ingestion (`<= 500` events), canonical payload checks, dedupe |
| `GET` | `/api/v1/events/{event_id}` | Event journal entry and active-generation outcome lookup |
| `POST` | `/api/v1/stores/{store_id}/day-close` | Idempotent business-day seal under canonical store mutex |
| `GET` | `/api/v1/stores/{store_id}/totals` | Store-day financial totals (`gross`, `returns`, `voids`, `adjustments`, `net`) |
| `POST` | `/api/v1/giftcards/{card_id}/load` | Gift-card creation or balance top-up (`Idempotency-Key`) |
| `POST` | `/api/v1/giftcards/{card_id}/leases` | Terminal-bound offline allowance issuance (`Idempotency-Key`) |
| `POST` | `/api/v1/giftcards/{card_id}/allowances` | Compatibility alias for terminal-bound offline lease issuance (`Idempotency-Key`) |
| `POST` | `/api/v1/giftcards/{card_id}/redeem-online` | Online gift-card redemption excluding offline lease reserves (`Idempotency-Key`) |
| `POST` | `/api/v1/giftcards/{card_id}/leases/{lease_id}/release` | Contiguous `lease_seq` (`1..finalized_seq`) finalized release (`Idempotency-Key`) |
| `GET` | `/api/v1/giftcards/{card_id}` | Current balance, exposure limits, active leases, and audit log |
| `POST` | `/api/v1/loyalty/{account_id}/opening-balance` | One-time loyalty opening balance (`Idempotency-Key`) |
| `POST` | `/api/v1/loyalty/{account_id}/burn-online` | Online loyalty point burn guarded against non-negative balance (`Idempotency-Key`) |
| `GET` | `/api/v1/loyalty/{account_id}` | PN-counter balance breakdown (`opening + sum(P) - sum(N)`) and audit trail |
| `POST` | `/api/v1/admin/rebuild` | Exclusive `writer_gate` shadow rebuild and atomic generation switch |

---

## 9. Running Automated Tests

Run the full automated test suite (`unit`, `property`, isolated PostgreSQL `integration`, and 2-replica `e2e`) via:

```bash
./run.sh verify
```

`./run.sh verify` automatically provisions a dedicated **`pos_ledger_test`** database for integration tests (which run `alembic downgrade base && upgrade head`), keeping the active **`pos_ledger`** application database intact. E2E tests (`tests/e2e`) execute against the running stack using isolated per-test identifiers without any migration resets.

Or run individual layers manually:

```bash
pytest -v tests/unit tests/property
TEST_DATABASE_URL="postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger_test" pytest -v tests/integration
TEST_DATABASE_URL="postgresql+psycopg://postgres:postgres@localhost:5433/pos_ledger" pytest -v tests/e2e
```

Verified baseline results on this codebase:
- **Unit, Property & Integration (`tests/unit`, `tests/property`, `tests/integration`):** `81 passed` (`0` failed, `0` skipped)
- **2-Replica Nginx E2E (`tests/e2e`):** `5 passed` (`0` failed, `0` skipped)

---

## 10. Running the 100,000-Event Verification Harness

The 100,000-event harness performs a full database reset (`alembic downgrade base && upgrade head`) and injects replica/connection faults. Accordingly, `./run.sh harness` refuses execution unless explicitly authorized:

```bash
./run.sh harness --confirm-destructive
# Equivalent direct command:
python -m harness.run --events 100000 --seed 42
```

Machine-readable outputs are saved under `harness/reports/` (`m6_report_seed_42.json`, `m6_summary_seed_42.csv`, `m6_outages_seed_42.csv`).

### Verified `seed=42`, `100,000`-Event Run Evidence
- **Submitted batch workload:** `100,000` events (`88,000` unique, `12,000` duplicate deliveries = `12.0%`, `3,000` orphan returns = `3.0%`).
- **4-way SHA-256 parity (`oracle == live == rebuild #1 == rebuild #2`):**
  `a7b4b19456c4d503bda771a5b69b877a45bc4c1de66c899d286eeb6fa328939a` (`0` mismatches across `store_day_totals`, closed-day integrity, gift cards, and loyalty PN-counters).
- **Shadow rebuild metrics (`88,864` replayed journal events):** `125,637.507ms` (Rebuild #1) and `126,502.139ms` (Rebuild #2); all 8 SQL invariant cross-checks passed.
- **Concurrent 50+ RPS read/write load:** `53.88` RPS achieved (`661/661` reads, `0` errors, `0` partial-batch visibility violations, `p50=65.599ms`, `p95=124.265ms`, `21` atomic sentinel batches `84,000 == 84,000`).
- **Scenario & fault-injection suites:** `20/20` simulated store outages recovered, `40`-card / `5`-store gift-card stress passed (`0` exposure/cap violations), `5`-mode loyalty permutation convergence passed (`0` mismatches), and `7/7` infrastructure/concurrency failure-recovery tests passed.

---

## 11. Stopping Safely

```bash
./run.sh down
```

`./run.sh down` stops and removes containers cleanly **without `-v`**, preserving the persistent `pg_data` PostgreSQL volume and ledger history across restarts. Re-running `./run.sh` brings the stack back online idempotently.

---

## 12. Known Limitations

- **Trusted internal terminals & UTC clock assumption:** Production authentication, mTLS, and cryptographic terminal signing are excluded; intake enforces a `-60s` future skew and `48h` max upload lateness window.
- **Single currency & single PostgreSQL primary:** Monetary amounts are integer minor units (`BIGINT`) with no FX conversion; HA failover / read replicas / multi-region active-active are out of scope.
- **Rebuild write pause:** `POST /api/v1/admin/rebuild` holds `writer_gate FOR UPDATE` during full journal replay (~126s at ~89k events); MVCC read queries remain unblocked on the active generation, while writers queue until the atomic pointer switch commits.
- **Local development credentials & host binding:** PostgreSQL binds only to `127.0.0.1:${POSTGRES_PORT:-5433}`. `.env.example` contains **local-development-only** sample credentials; Compose does not supply fallback passwords if `.env` omits them.
- **Database reset behavior:** `./run.sh` and `./run.sh down` never reset databases. `./run.sh verify` resets only the dedicated `pos_ledger_test` database (`tests/integration/conftest.py` refuses non-`*_test` databases unless `ALLOW_DESTRUCTIVE_TEST_DB=true`). Only `./run.sh harness --confirm-destructive` (or direct `python -m harness.run` without `--no-reset`) resets `pos_ledger`.
- **Platform compatibility:** `run.sh` targets Linux and macOS (Docker Engine + Docker Compose v2), and also handles WSL2 and Windows Git Bash `.venv` paths.

---

## 13. Next Steps With Another Week

1. **Incremental checkpointed rebuilds & 10M-event scale:** Snapshot baseline generations so `POST /api/v1/admin/rebuild` replays only events after a verified checkpoint instead of scanning the entire journal from genesis.
2. **Terminal identity & cryptographic lease signing:** Authenticate terminal API calls (mTLS / JWT) and sign offline gift-card leases and monotonic `lease_seq` high-watermarks to eliminate terminal spoofing trust assumptions.
3. **PostgreSQL partitioning & hot-path batching:** Range-partition `event_log`, `store_day_entries`, and `audit` tables by `ledger_seq` / `generation_id` and batch intra-request ORM writes to lower P95 ingestion latency at 2,400-terminal concurrency.
4. **Operational observability & backups:** Export OpenTelemetry traces, Prometheus metrics (lock-wait histograms, batch queue depth, rebuild duration), automated WAL archiving/PITR backups, and automated restore drills.
5. **Transactional outbox:** Stream committed ledger outcomes to downstream BI/ERP consumers cleanly via a PostgreSQL outbox table without dual-write risk.
6. **Multi-currency & payment-provider adapters:** Introduce explicit ISO-4217 currency partitioning per ledger entry and pluggable settlement gateways.
