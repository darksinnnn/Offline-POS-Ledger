# Design Summary — Offline POS Ledger

## Problem and Hard Core

A retail chain operates `300` stores and `2,400` terminals that buffer sales, returns, voids, gift-card redemptions, and loyalty operations during extended connectivity outages (`~6h` outages, up to `48h` delayed delivery). The hard core is maintaining strict accounting, cap-safety, and convergence invariants under duplicate deliveries, out-of-order arrivals, day-close races, and multi-replica concurrency without distributed brokers or cache drift.

### Seven Core Invariants

1. **Idempotent effect:** Every unique `event_id` produces at most one `event_log` row and one committed financial effect; payload conflict on a reused `event_id` aborts the entire batch (`409`).
2. **Sales/return/void bounds:** Accepted returns for a sale satisfy `0 <= sum(returns) <= original_amount_minor`; voids are mutually exclusive with accepted returns; out-of-order orphans resolve in void-first priority when the sale arrives.
3. **Immutable closed store-days:** Once `(store_id, business_date)` is sealed, its `store_day_totals` row never mutates; late economic-date activity posts as a signed linked `ADJUSTMENT` onto the earliest open date.
4. **Gift-card exposure bound:** At every commit, `SUM(remaining_allowance_minor across ACTIVE/AWAITING_RECONCILIATION leases) <= current_balance_minor + max_exposure_minor`, and per-store unreleased allowances never exceed `max_store_allowance_minor`.
5. **Online spendable floor:** Online gift-card redemptions cannot spend funds reserved by unreleased offline leases; online loyalty burns cannot drive balances negative.
6. **Loyalty convergence:** Per-store PN-counters obey `balance = opening_balance + SUM(P[store]) - SUM(N[store])` across any arrival permutation.
7. **Deterministic rebuild parity:** Replaying `event_log` in ascending `(store_seq, ledger_seq)` order produces the exact same canonical `store_day_totals` SHA-256 as live ingestion.

---

## Component Architecture

```mermaid
flowchart LR
    T[POS Terminals / Harness] --> N[Nginx :8000]
    N --> A1[FastAPI Replica 1]
    N --> A2[FastAPI Replica 2]
    A1 --> DB[(PostgreSQL 18.6)]
    A2 --> DB
    S[Advisory-Locked Scheduler] --> DB
```

Two stateless single-worker FastAPI replicas sit behind Nginx and share one PostgreSQL 18.6 database as the sole source of truth. A single advisory-locked scheduler replica executes periodic due day closes and expired lease releases. All API containers run under least-privilege `ledger_runtime` (no `TRUNCATE`, no table ownership, no `UPDATE`/`DELETE` on `event_log`).

---

## Data Model

- **Immutable journal:** `event_batches`, `event_log` (UUID identity, canonical `payload_hash`, `store_seq`, centralized UTC `received_at`/`decision_at`, derived `economic_business_date`, PostgreSQL triggers blocking `UPDATE`/`DELETE`), `store_streams`, and `api_idempotency`.
- **Locking & control:** Singleton `writer_gate`, `aggregate_mutexes` (`aggregate_type`, `aggregate_id`), singleton `simulation_clock`, `projection_generations`, and `projection_control` (`active_generation_id`).
- **Generation-keyed projections:** Every read-model row carries `generation_id`: `event_outcomes`, `store_business_days`, `store_day_entries`, `store_day_totals`, `sales`, `return_identities`, `void_identities`, `gift_cards`, `gift_card_leases`, `gift_card_lease_sequences`, `gift_card_audit`, `loyalty_accounts`, `loyalty_components`, and `loyalty_audit`.

---

## Consistency, Concurrency, and Lock Ordering

Every write request executes inside one ACID PostgreSQL transaction: capture lock-guarded timestamps (`clock_timestamp()` in production; monotonic `simulation_clock` row in test/simulation profiles), persist journal identity, and apply projection updates atomically.

Conflicting transactions acquire `writer_gate FOR SHARE` (allowing concurrent writes while deferring to exclusive rebuilds) and then lock exact `aggregate_mutexes` rows in one strict canonical hierarchy:

`sale_ref` → `store` → `giftcard` → `loyalty` (sorted lexicographically by ID within each category).

Consistent lock ordering eliminates systematic multi-key deadlocks; residual contention yielding PostgreSQL `40P01` (deadlock) or `40001` (serialization) retries cleanly with bounded exponential jitter (non-retryable conflicts fail closed).

---

## Business-Day Handling

Terminals never authoritatively set `business_date`. Services derive `economic_business_date` centrally from UTC `occurred_at` and the store's IANA timezone against a `02:00` local cutoff (`compute_close_instant_utc` handles spring-forward nonexistent times and fall-back `fold=0` ambiguity deterministically). Incoming batches automatically catch up any due `<= latest_due_business_date(decision_at)` closes under the store mutex before posting events. Concurrent `day-close` vs `event` ingestion serializes cleanly on `LockKey("store", store_id)` — posting either before seal or as a linked `ADJUSTMENT` afterward.

---

## Gift-Card Protection

Offline capacity is issued via terminal-bound `gift_card_leases` rather than shared store limits so disconnected tills cannot multiply exposure. On `POST /leases` (and `POST /allowances`), the card lock checks both total unreleased allowances (`<= balance + E_max`) and per-store caps (`<= A_store_max`). Syncing offline redemptions enforces terminal ownership, uniqueness per `(generation_id, lease_id, lease_seq)` (`1..N` per lease), `issued_at <= occurred_at < expires_at`, and `decision_at <= reconciliation_deadline` (`expires_at + 48h`). Expired leases keep capacity reserved until either reconciliation grace expires (`as_of > reconciliation_deadline`) or a terminal explicitly finalizes contiguous sequences `1..finalized_seq`. Online redemptions (`POST /redeem-online`) check `max(0, current_balance - total_unreleased_lease_allowance)`.

---

## Loyalty PN-Counter

Each `(generation_id, account_id, store_id)` row stores grow-only cumulative `earned_points` (`P[store]`) and `burned_points` (`N[store]`) components. Because addition per store is commutative and associative, offline burns and earns converge to identical account totals regardless of arrival order or duplicates. When `balance < 0`, the account transitions to `NEGATIVE_BALANCE` (`debt_points = -balance`), recorded in `loyalty_audit`, blocking subsequent online burns until future earns restore a non-negative balance.

---

## Failure Handling & Atomic Read-Model Rebuild

Client retries after dropped connections or `504` timeouts re-hit committed `event_log` / `api_idempotency` records cleanly without duplicate effects; mid-transaction exceptions roll back all journal and projection writes. Events older than `48h` or `>60s` in the future are durably logged as `REJECTED` outcomes with zero financial impact.

`POST /api/v1/admin/rebuild` acquires exclusive `writer_gate FOR UPDATE` (pausing concurrent writers while MVCC readers continue reading `active_generation_id`), replays immutable `event_log` rows into a fresh `BUILDING` generation via chunked multi-row inserts, runs 8 independent SQL invariant checks (scoping `SET LOCAL enable_nestloop = off` because least-privileged `ledger_runtime` cannot run `ANALYZE` on un-analyzed shadow generations), compares canonical `store_day_totals` SHA-256 against the active generation, and flips `projection_control.active_generation_id` atomically before committing. Any invariant failure rolls back with zero impact on live traffic.

---

## Deliberately Left Out

Kafka/event brokers, Redis caches, terminal/admin UI, production authentication/mTLS, multi-currency FX, multi-region HA, and 10M-row benchmark snapshots are excluded to keep transactional correctness proofs verifiable within PostgreSQL.

---

## What We Would Do With Another Week

- **10-million-event snapshots and incremental replay:** Persist periodic checkpoint generations so rebuilds replay only the delta above a verified `ledger_seq` high-watermark rather than scanning genesis history.
- **Terminal authentication and cryptographic lease signing:** Add per-terminal credentials (mTLS / short-lived JWTs) and server-signed offline lease tokens + high-watermark receipts.
- **Backup, disaster recovery, and operational observability:** Configure automated PITR WAL archiving, OpenTelemetry traces, Prometheus latency/lock-wait metrics, and alert thresholds on rebuild/scheduler lag.
- **PostgreSQL performance and partitioning improvements:** Partition `event_log`, `store_day_entries`, and audit tables by `ledger_seq` / `generation_id` and convert remaining multi-event batch loops into pipelined bulk SQL statements.
- **Transactional outbox for downstream analytics:** Add a PostgreSQL outbox table written inside the ledger transaction for lossless async export to data warehouses and ERP systems.
- **Multi-currency and real payment-provider integration:** Partition ledger balances by ISO-4217 currency code and integrate settlement/chargeback webhooks via idempotent adapter services.
