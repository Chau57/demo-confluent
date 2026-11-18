# RetailSync — Confluent CDC demo

> **Foundation migration:** the checked-in application is the earlier inventory CDC lab.
> The approved RetailSync MVP target, ownership boundaries, and incremental migration plan are
> defined in [`specs/001-foundation.md`](specs/001-foundation.md) and
> [`docs/architecture.md`](docs/architecture.md). The application code is intentionally not
> rewritten wholesale during SPEC-001.

The canonical local infrastructure lifecycle is:

```bash
./infrastructure/scripts/provision.sh
./infrastructure/scripts/deploy.sh connectors   # enabled as SPEC-003/004 artifacts land
./infrastructure/scripts/status.sh
./infrastructure/scripts/destroy.sh             # dry run; preserves data
./infrastructure/scripts/destroy.sh --execute    # confirmed removal; preserves volumes
```

Use `--volumes` with `destroy.sh --execute` only when persistent local data should also be
deleted. Volume deletion additionally requires `--confirm-volumes=delete-retailsync-volumes`.
These scripts do not provision, inspect, or remove Confluent Cloud resources. `provision.sh`
downloads and SHA-256 verifies the version-pinned Flink connector JARs before starting Compose.
The deploy wrapper currently refuses to deploy the old `inventory.*` lab unless the operator
explicitly sets `RETAILSYNC_ALLOW_LEGACY_DEPLOY=true`.

Apply source schema migrations and load deterministic business data with:

```bash
alembic upgrade head
python db/seeds/seed.py
```

The seed is repeatable and creates 3 stores and 1 distribution center (`DC-HCM`), 200 products,
100 customers, and 800 opening balances. The distribution center holds 2,000 to 5,000 units per
product and ships to stores through `/api/transfers`. On an existing database, apply
`db/migrations/005_stock_transfers.sql` to both the source and the target database before
re-seeding (`alembic upgrade head` does it for the source). The React + TypeScript + Tailwind UI
source is in `frontend/`; use `npm run dev` for
local UI development or `npm run build` for a production bundle.

## Python Kafka smoke test

The repository includes a small connectivity test following Confluent's official Python client
guide. It creates `retailsync.python-smoke`, produces one keyed JSON event, consumes the same
event with a unique group, and closes both clients cleanly.

```powershell
.\.venv\Scripts\python.exe -m pip install -r scripts\requirements-kafka.txt
$env:KAFKA_BOOTSTRAP = "localhost:9092"
.\.venv\Scripts\python.exe scripts\kafka_smoke.py
```

For Confluent Cloud, also set `KAFKA_SECURITY_PROTOCOL=SASL_SSL`,
`KAFKA_SASL_MECHANISM=PLAIN`, and the cluster API key/secret variables documented in
`infrastructure/.env.example`. The smoke test never creates a cluster or other paid resource.

RetailSync demonstrates a hybrid real-time Confluent architecture. FastAPI commits
transactional operations directly to PostgreSQL. Debezium then captures committed database
changes for Kafka, replication, and downstream Flink processing.

```mermaid
flowchart LR
    UI[Customer / Admin UI] --> API[FastAPI]
    API -->|atomic transaction| SRC[(PostgreSQL source)]
    SRC -->|committed WAL| DBZ[Debezium source connector]
    DBZ --> K
    K --> JDBC[JDBC sink connector]
    JDBC --> TGT[(PostgreSQL target)]
    K --> FLINK[Flink SQL]
    FLINK -->|availability / alerts| UI
```

The HTTP response depends only on the source PostgreSQL transaction. Kafka, connectors, Flink,
and the target database may be unavailable without blocking inventory writes. Debezium captures
the committed source WAL, and JDBC Sink materializes the replicated target independently.

| Responsibility | Component | Main topics |
|---|---|---|
| Transaction owner | FastAPI + PostgreSQL | Source tables and atomic inventory updates |
| Source/master-data connector | Debezium Kafka Connect | Governed `retailsync.cdc.<table>` Avro envelopes |
| Target materialization | JDBC Sink connector | Consumes Debezium CDC topics |
| Real-time analytics | Flink SQL | Consumes `retailsync.cdc.*`; produces `inventory.availability`, `inventory.low_stock_alerts`, `customer.loyalty_scores`, `replenishment.requests` |

## Interfaces

- Customer storefront: `http://localhost:8000/customer`
- Pipeline demo dashboard: `http://localhost:8000/admin`
- FastAPI documentation: `http://localhost:8000/docs`
- Confluent Control Center: `http://localhost:9021`
- Kafka Connect API: `http://localhost:8083`

### Pipeline demo dashboard (`/admin`)

Run a sale, restock or return and watch the same stock change arrive in three places: the
**source** database (written by the API), the **replica** (Debezium → Kafka → JDBC sink) and
**Flink availability** (Flink SQL → serving table). The page polls `GET /api/demo/comparison`,
which is read-only, and shows per-copy lag measured from the browser clock after the source
commit. The Debezium, Kafka and Flink nodes are marked as inferred because only the database
copies can be read. It needs `SERVING_DB_URL` pointing at the target database; without it the
page still works and reports the replica and Flink columns as not readable.

## CDC replication

Debezium snapshots and tails the eleven allowlisted RetailSync source/reference tables. Full
Debezium envelopes are retained on compacted `retailsync.cdc.<table>` topics; JDBC sinks
unwrap at the target boundary, upsert by Avro record key, and hard-delete on tombstones.
See [the CDC contracts](docs/cdc-contracts.md) and [local operations](confluent/README.md).

## Data lineage

[`docs/data-lineage.md`](docs/data-lineage.md) shows Postgres → Debezium → `retailsync.cdc.*` →
JDBC replica and Flink → serving topics → serving tables → API endpoints, with an edge table and
a per-source-table trace to each endpoint. It is generated from the connector configs, Flink SQL,
and backend routers, so it cannot drift silently:

```bash
python scripts/generate_lineage.py          # regenerate the document
python scripts/generate_lineage.py --check  # exit 1 if it is stale (also enforced by pytest)
```

This is *declared* lineage, not runtime telemetry; it does not prove records flowed. Confluent's
interactive Stream Lineage is documented as a Confluent Cloud feature (Platform clusters appear
there only after registration with Unified Stream Manager); it is not part of this local stack.


## Integration validation and demo (SPEC-005)

[`scripts/demo.sh`](scripts/demo.sh) wraps the existing lifecycle scripts (run with `bash`):

```bash
bash scripts/demo.sh provision                  # start local infrastructure (idempotent)
bash scripts/demo.sh deploy                     # roles, connectors, Flink jobs (idempotent)
bash scripts/demo.sh seed                       # alembic upgrade head + deterministic seed
bash scripts/demo.sh run                        # the four end-to-end scenarios + evidence
bash scripts/demo.sh inspect                    # component status + CDC convergence
bash scripts/demo.sh cleanup                    # dry run: lists what would be removed
bash scripts/demo.sh cleanup --execute          # removes only Compose project 'retailsync'
```

`cleanup` reports remaining containers and project volumes afterwards. Volumes survive unless
`--volumes --confirm-volumes=delete-retailsync-volumes` is also given; cloud resources and
unrelated containers, volumes, and topics are never touched. The backend container receives
`SERVING_DB_URL` for derived reads but does not depend on the replica for writes.

`scripts/e2e_validation.py` drives the real API and observes the replica, Kafka, and serving
API for: completed sale, low-stock transition, loyalty award, and partial return (default).
Extra cases: `concurrent_sale`, `duplicate_events`, `throughput_burst` (`--burst N`), and the
disruptive `connector_restart` / `flink_recovery` (need `--allow-disruptive`; they restart only
RetailSync's own connectors and Flink jobs). Each run writes `evidence/<run-id>.json` with the
input IDs, correlation id (`<run-id>:<scenario>`), expected and observed state, the polling
bound, and these timestamps: `source_commit`, `cdc_record` (Kafka record time),
`flink_output` (Kafka record time), `replica_visible`, and `serving_visible`. Any interval
without both endpoints is reported as `not measured`.

Test suites:

```bash
python -m pytest tests                                   # fast: unit, static, lifecycle safety
RETAILSYNC_TEST_DB_URL=... python -m pytest tests/test_retail_integration.py   # DB integration
RETAILSYNC_CDC_LIVE=1 python -m pytest tests/test_cdc_replication.py           # CDC (connector)
RETAILSYNC_E2E_LIVE=1 python -m pytest tests/test_integration_validation.py    # full stack
RETAILSYNC_E2E_LIVE=1 RETAILSYNC_E2E_DISRUPTIVE=1 python -m pytest tests/test_integration_validation.py
```

The live runner needs `psycopg2` and `confluent-kafka` (`scripts/requirements-kafka.txt`) and
reads `RETAILSYNC_API_URL`, `RETAILSYNC_E2E_SOURCE_DB_URL`, `RETAILSYNC_E2E_TARGET_DB_URL`,
`CONNECT_URL`, and `KAFKA_BOOTSTRAP` (defaults match the local Compose ports).

### Measured results

No baseline run against the full stack has been recorded yet, so **no latency, throughput, or
timeout envelope is claimed**: every figure is `not measured` until `demo.sh run` produces an
evidence file. After a baseline, copy figures from that file (with its run id) into this
section; do not estimate them.

## Repository layout

```text
backend/                       FastAPI application and browser UI
confluent/                     connector configs, Flink SQL, scripts, tests
db/migrations/                 source and target schemas
db/seeds/                      demo data loader
data/                          processed datasets and demo scenarios
scripts/                       data ingestion and transformation setup
specs/                         design notes and implementation checklists
docker-compose.yml             databases, backend, Control Center
docker-compose.confluent.yml   Kafka, Connect, Schema Registry, optional Flink
```

## Quick start

Copy the environment template:

```powershell
Copy-Item .env.example .env
```

### Confluent Cloud Flink inventory pipeline

Use the project's root virtual environment and install the Flink dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r confluent/scripts/requirements.txt
```

Fill in the Confluent Cloud Flink variables documented in `.env.example`, then
create the inventory tables and start the continuous aggregation:

```powershell
.\.venv\Scripts\python run_flink_sql.py
```

The command is safe to run again: table creation uses `IF NOT EXISTS`, and an
already-running inventory aggregation statement is reused.

Start the platform:

```powershell
docker compose -f docker-compose.yml -f docker-compose.confluent.yml up -d --build
```

Seed the source database:

```powershell
.\.venv\Scripts\python.exe db\seeds\seed.py
```

Register the connectors:

```powershell
.\confluent\scripts\register_connectors.ps1
```

Verify the pipeline:

```powershell
.\confluent\run_replication_tests.ps1 -Test preflight
.\confluent\run_replication_tests.ps1
```

The backend requires only the source database URL. Pipeline tools may separately use the target
database URL:

```dotenv
SOURCE_DB_URL=postgresql+asyncpg://retail_user:retail_pass@localhost:5432/retail_source
CONFLUENT_TARGET_DB_URL=postgresql+asyncpg://retail_user:retail_pass@localhost:5434/retail_confluent_target
```

## What to verify

- Inventory operations commit atomically in the source without waiting for Kafka.
- Debezium and JDBC Sink connectors report `RUNNING`.
- Source and Confluent target quantities and versions converge.
- The storefront refreshes source inventory without depending on Kafka availability.

## Optional Flink path

The four Flink jobs in `confluent/flink/` (local) and `confluent/flink-cloud/` (Confluent
Cloud) read the `retailsync.cdc.*` topics. They produce derived availability, low-stock,
loyalty and replenishment topics and do not write the primary inventory state used by the
storefront. The replenishment output, `replenishment.requests`, is read by
`scripts/replenishment_consumer.py`, which opens stock transfers through `POST /api/transfers`
(see "Replenishment demo" below). See
[docs/architecture.md](docs/architecture.md),
[confluent/README.md](confluent/README.md) and
[specs/setup-flink-pipeline.md](specs/setup-flink-pipeline.md).

### Replenishment demo

With the stack and the four Flink jobs running, a store that falls to its low-stock threshold
appears on `replenishment.requests`, and the consumer turns it into a transfer:

```powershell
.\.venv\Scripts\python.exe -m pip install -r scripts\requirements-kafka.txt
# Kafka and Schema Registry settings come from infrastructure/.env
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance          # keep running
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance --once   # drain, then exit
```

Omit `--auto-advance` to leave transfers `REQUESTED` and ship them yourself with
`POST /api/transfers/{id}/ship` and `/receive`. Once a transfer is received, the store balance
rises, CDC carries it to Flink, and the request is withdrawn from the topic.

## Ports

| Port | Service |
|---:|---|
| 5432 | PostgreSQL source |
| 5434 | PostgreSQL Confluent target |
| 8000 | FastAPI and web UI |
| 8081 | Schema Registry |
| 8082 | Flink dashboard |
| 8083 | Kafka Connect |
| 9021 | Confluent Control Center |
| 9092 | Kafka host listener |

## Stop

```powershell
docker compose -f docker-compose.yml -f docker-compose.confluent.yml down
```

Named volumes are preserved unless `-v` is explicitly added.
