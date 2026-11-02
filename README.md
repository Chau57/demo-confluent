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
| Transaction owner | FastAPI + PostgreSQL | Source tables and atomic inventory movements |
| Source/master-data connector | Debezium Kafka Connect | `inventory.products`, `inventory.stores`, `inventory.raw_customers`, plus persistence CDC topics |
| Target materialization | JDBC Sink connector | Consumes Debezium CDC topics |
| Real-time analytics | Flink SQL | Consumes `inventory.events` |

## Interfaces

- Customer storefront: `http://localhost:8000/customer`
- FastAPI documentation: `http://localhost:8000/docs`
- Confluent Control Center: `http://localhost:9021`
- Kafka Connect API: `http://localhost:8083`

## Five-dataset transport pipeline

The infrastructure supports five independent dataset routes from the same PostgreSQL source
to the same target. These routes are operated through connector and Flink tooling rather than
through backend dashboard endpoints:

| Route | Source topic | Processing | Target table |
|---|---|---|---|
| Customers | `inventory.raw_customers` | Direct CDC replication | `raw_customers` |
| Sales | `inventory.raw_sales` | Direct CDC replication | `raw_sales` |
| Inventory | `inventory.raw_inventory` | Flink stock classification and replenishment calculation | `inventory_health` |
| Shipments | `inventory.raw_shipments` | Direct CDC replication | `raw_shipments` |
| Sensors | `inventory.raw_sensors` | Direct CDC replication | `raw_sensors` |

Provision or upgrade these routes after starting Docker:

```powershell
.\scripts\setup_transform_demo.ps1
```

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

The stock-availability job consumes FastAPI business facts from
`inventory.events`; the transform demos continue to consume raw CDC topics.
Flink produces derived availability and low-stock topics and does not write the
primary inventory state used by the storefront. Before the first deployment,
run `confluent/scripts/bootstrap_flink.py` once to publish the current opening
balances to `inventory.opening_balances.v2`. See
[confluent/README.md](confluent/README.md) and
[specs/setup-flink-pipeline.md](specs/setup-flink-pipeline.md).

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
