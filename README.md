# RetailSync — Neon + Confluent Cloud CDC demo

RetailSync is a retail application (FastAPI + static pages) whose committed PostgreSQL changes are
streamed through Confluent Cloud: Debezium → Kafka → JDBC sink replica, and Flink SQL →
derived availability, low-stock and replenishment topics.

There are two profiles:

| Profile | Stack | Spec to follow |
|---|---|---|
| **Reference (primary)** | Two Neon Postgres projects, managed Debezium + JDBC sink connectors, Confluent Cloud Flink | [`specs/006-neon-confluent-cloud-runbook.md`](specs/006-neon-confluent-cloud-runbook.md) |
| Optional local | Docker: Postgres, Kafka, Schema Registry, Connect, Flink (self-managed) | [`confluent/README.md`](confluent/README.md), `infrastructure/scripts/` |

The reference profile is verified end to end. The local profile is kept as an offline
alternative and is not re-validated against every change.

```mermaid
flowchart LR
    UI[Customer / Admin UI] --> API[FastAPI]
    API -->|atomic transaction| SRC[(Neon source)]
    SRC -->|committed WAL| DBZ[Managed Debezium]
    DBZ --> K[(Kafka retailsync.cdc.*)]
    K --> JDBC[Managed JDBC sink]
    JDBC --> TGT[(Neon target)]
    K --> FLINK[Cloud Flink SQL]
    FLINK -->|availability / alerts| K2[(Derived topics)]
    K2 --> JDBC2[Serving sinks]
    JDBC2 --> TGT
    TGT -->|eventual reads| API
```

The HTTP response depends only on the source transaction. Kafka, connectors, Flink and the
target database can be unavailable without blocking writes.

| Responsibility | Component | Main topics |
|---|---|---|
| Transaction owner | FastAPI + source Postgres | Source tables, atomic inventory updates |
| Capture | Debezium (2 connectors: reference and transactions) | `retailsync.cdc.<table>` (11 topics) |
| Replication | JDBC sink connectors (11) | Consume the CDC topics |
| Real-time analytics | Flink SQL (3 statements) | `inventory.availability`, `inventory.low_stock_alerts`, `replenishment.requests` |
| Serving | JDBC sink connectors (2) | Write availability and alerts to the target |

## Specs

Read in order. Each spec states its status, files and acceptance checks. See
[`specs/README.md`](specs/README.md).

| Spec | Subject |
|---|---|
| [001](specs/001-foundation.md) | Foundation: ownership, runtime, configuration, lifecycle |
| [002](specs/002-retail-core.md) | Retail core: schema, API routes, seed data, static UI |
| [003](specs/003-cdc-replication.md) | CDC replication: Debezium, JDBC sinks, topics |
| [004](specs/004-flink-processing.md) | Flink processing: availability, alerts, replenishment |
| [005](specs/005-integration-validation.md) | Integration validation and measured results |
| [006](specs/006-neon-confluent-cloud-runbook.md) | Neon + Confluent Cloud runbook (reference profile) |

## Quick start (reference profile)

Full steps, gates and teardown are in SPEC-006. In short:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend\requirements.txt   # Python 3.11; see SPEC-006 for 3.13
.\.venv\Scripts\python.exe -m pip install -r confluent\scripts\requirements.txt -r scripts\requirements-kafka.txt
Copy-Item .env.example .env                                              # fill in; never commit .env
.\.venv\Scripts\python.exe scripts\setup_neon_db.py                      # schemas and roles on both Neon projects
.\.venv\Scripts\python.exe db\seeds\seed.py                              # deterministic demo data
.\.venv\Scripts\python.exe confluent\scripts\register_schemas.py register
.\.venv\Scripts\python.exe confluent\scripts\deploy_managed_connectors.py status
.\.venv\Scripts\python.exe confluent\scripts\deploy_flink_cloud.py status
```

Start the API (loopback only) and run the end-to-end check:

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
.\.venv\Scripts\python.exe scripts\pipeline_demo_run.py      # exits 0 only on PASS
```

Cloud resources cost money while they exist. When idle, run `scripts\teardown_cloud.ps1`
(see SPEC-006 for what it removes).

## Interfaces

- Customer storefront: `http://127.0.0.1:8000/customer`
- Pipeline demo dashboard: `http://127.0.0.1:8000/admin` (aliases `/dashboard`, `/transforms`)
- FastAPI documentation: `http://127.0.0.1:8000/docs`

There is a single demo UI, served by FastAPI on port `8000`. It is plain HTML, CSS and JavaScript
in `backend/static/`, so there is no Node build step.

The `/admin` page runs a sale, restock or return and shows the same stock change in the
**source** database, the **replica** (Debezium → Kafka → JDBC sink) and **Flink availability**.
It polls the read-only `GET /api/demo/comparison` and shows per-copy lag measured from the
browser clock. Each row reports a status per copy (`SYNCED`, `LAGGING`, `MISMATCH`, `MISSING`,
`UNAVAILABLE`; see [`docs/api-contracts.md`](docs/api-contracts.md)). It needs `SERVING_DB_URL`
pointing at the target database; without it the replica and Flink columns are reported as not
readable.

## Data lineage

[`docs/data-lineage.md`](docs/data-lineage.md) shows Postgres → Debezium → `retailsync.cdc.*` →
JDBC replica and Flink → derived topics → serving tables → API endpoints. It is generated from
the connector configs, Flink SQL and backend routers, so it cannot drift silently:

```bash
python scripts/generate_lineage.py          # regenerate the document
python scripts/generate_lineage.py --check  # exit 1 if it is stale (also enforced by pytest)
```

This is *declared* lineage, not runtime telemetry. Confluent Cloud's Stream Lineage shows the
runtime view.

## Replenishment demo

A store that falls to its low-stock threshold appears on `replenishment.requests`. The consumer
treats that row as a signal and sends only the store and product to
`POST /api/replenishment/requests`; the backend recomputes the quantity from current stock and
opens the transfer. Kafka and Schema Registry settings come from the root `.env`.

```powershell
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance          # keep running
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance --once   # drain, then exit
```

Without `--auto-advance`, transfers stay `REQUESTED`; ship and receive them with
`POST /api/transfers/{id}/ship` and `/receive`. Once received, the store balance rises, CDC
carries it to Flink, and the request is withdrawn from the topic.

With `--auto-advance` the consumer also sweeps open `REQUESTED` and `SHIPPED` transfers at start
and every `--recovery-interval` seconds (default 30, 0 disables the periodic sweep), so a transfer
left open by a restart or an empty DC is resumed. API failures are retried with exponential
backoff from `--retry-delay` up to `--max-retry-delay`.

## Python Kafka smoke test

`scripts/kafka_smoke.py` creates `retailsync.python-smoke`, produces one keyed JSON event,
consumes it with a unique group and closes both clients. For Confluent Cloud set
`KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_MECHANISM=PLAIN` and the cluster API key/secret
variables from `.env.example`.

```powershell
$env:KAFKA_BOOTSTRAP = "localhost:9092"   # local profile; use the Cloud bootstrap otherwise
.\.venv\Scripts\python.exe scripts\kafka_smoke.py
```

## Metrics and benchmark

The API serves Prometheus counters at `GET /metrics` (JSON at `/metrics/json`) and returns an
`X-Correlation-ID` header on every response. `scripts/benchmark.py` runs throughput, latency,
concurrency and reconciliation scenarios and writes JSON, CSV and Markdown reports to
`benchmark_results/`. Details: [`docs/observability.md`](docs/observability.md).

```powershell
.\.venv\Scripts\python.exe scripts\benchmark.py --dry-run
.\.venv\Scripts\python.exe scripts\benchmark.py --profile local --duration 5
```

## Tests

```bash
python -m pytest tests                                                          # fast: unit, static, lifecycle safety
RETAILSYNC_TEST_DB_URL=... python -m pytest tests/test_retail_integration.py    # DB integration
RETAILSYNC_TEST_DB_URL=... python -m pytest tests/test_transaction_correctness.py  # transactions, concurrency, invariants
RETAILSYNC_CDC_LIVE=1 python -m pytest tests/test_cdc_replication.py            # CDC (local connector)
RETAILSYNC_E2E_LIVE=1 python -m pytest tests/test_integration_validation.py     # full local stack
```

Observed results of the reference profile (PASS runs, per-table convergence) are recorded in
[SPEC-005](specs/005-integration-validation.md). Do not estimate figures; copy them from a run.

## Optional local profile

```bash
./infrastructure/scripts/provision.sh           # starts Compose, downloads and verifies Flink JARs
./infrastructure/scripts/deploy.sh connectors   # roles + connectors
./infrastructure/scripts/deploy.sh flink
./infrastructure/scripts/status.sh
./infrastructure/scripts/destroy.sh --execute   # dry run without --execute; preserves volumes
bash scripts/demo.sh run                        # the end-to-end scenarios (scripts/e2e_validation.py)
```

Compose files: `docker-compose.yml` (databases, backend), `docker-compose.confluent.yml`
(Kafka, Connect, Schema Registry, Flink), `docker-compose.observability.yml` (Prometheus,
Grafana; see [`docs/observability.md`](docs/observability.md)). Stop with
`docker compose -f docker-compose.yml -f docker-compose.confluent.yml down`; volumes are kept
unless `-v` is added. Local ports: 5432/5434 Postgres, 8000 API, 8081 Schema Registry, 8082
Flink, 8083 Connect, 9092 Kafka.

## Repository layout

```text
backend/            FastAPI app, static pages (/admin, /customer)
confluent/          connectors/*.json, flink-cloud/*.sql, flink/*.sql, scripts/, schemas/
db/                 alembic/, migrations/*.sql, seeds/seed.py
scripts/            setup_neon_db.py, pipeline_demo_run.py, neon_e2e_check.py, e2e_validation.py,
                    replenishment_consumer.py, benchmark.py, generate_lineage.py,
                    teardown_cloud.ps1, demo.sh
infrastructure/     local-profile lifecycle scripts and .env.example
observability/      Prometheus/Grafana for Confluent Cloud metrics
benchmark_results/  output of scripts/benchmark.py
docs/               architecture, contracts, setup, runbooks, generated lineage
specs/              SPEC-001 to SPEC-006
tests/              pytest suite
```
