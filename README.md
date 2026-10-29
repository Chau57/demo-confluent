# RetailSync — Confluent CDC demo

RetailSync demonstrates a hybrid real-time Confluent architecture. FastAPI is
the producer for transactional commands (`sell`, `checkout`, `restock`,
`return`, and `transfer`), while Debezium is the source connector for database
CDC and master/reference data.

```mermaid
flowchart LR
    UI[Customer / Admin UI] --> API[FastAPI producer]
    API -->|inventory.commands| K[(Kafka)]
    K --> PROC[Inventory command processor]
    PROC -->|atomic transaction| SRC[(PostgreSQL source)]
    PROC -->|inventory.events| K

    SRC -->|products / customers / stores + persisted state| DBZ[Debezium source connector]
    DBZ --> K
    K --> JDBC[JDBC sink connector]
    JDBC --> TGT[(PostgreSQL target)]
    K --> FLINK[Flink SQL]
    FLINK -->|availability / alerts| UI
```

The HTTP response remains synchronous for the demo UI: the API publishes a
command and waits for its Kafka consumer result. A successful processor commit
emits an `inventory.events` business fact. Debezium independently captures the
source WAL, and JDBC Sink materializes the replicated target used by the lag
comparison dashboard.

| Responsibility | Component | Main topics |
|---|---|---|
| Transaction producer | FastAPI | `inventory.commands` |
| Transaction processor / fact producer | FastAPI worker | `inventory.events`, `inventory.command-results` |
| Source/master-data connector | Debezium Kafka Connect | `inventory.products`, `inventory.stores`, `inventory.raw_customers`, plus persistence CDC topics |
| Target materialization | JDBC Sink connector | Consumes Debezium CDC topics |
| Real-time analytics | Flink SQL | Consumes `inventory.events` |

## Interfaces

- Customer storefront: `http://localhost:8000/customer`
- Admin and replication dashboard: `http://localhost:8000/admin`
- Five-route CDC dashboard: `http://localhost:8000/transforms`
- FastAPI documentation: `http://localhost:8000/docs`
- Confluent Control Center: `http://localhost:9021`
- Kafka Connect API: `http://localhost:8083`

## Five-dataset transport demo

The `/transforms` page demonstrates five independent dataset routes from the
same PostgreSQL source to the same target. Transformation is optional:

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

The two required application database URLs are:

```dotenv
SOURCE_DB_URL=postgresql+asyncpg://retail_user:retail_pass@localhost:5432/retail_source
CONFLUENT_TARGET_DB_URL=postgresql+asyncpg://retail_user:retail_pass@localhost:5434/retail_confluent_target
```

## What to verify

- Inventory operations pass through Kafka and commit atomically in the source.
- `/api/inventory/command-bus/status` reports `ready: true`.
- Debezium and JDBC Sink connectors report `RUNNING`.
- Source and Confluent target quantities and versions converge.
- `/api/comparison/validate` reports all rows in sync.
- Load tests return Confluent max, average, p50, and p95 lag.
- The event bridge updates the browser when Kafka receives a change and when the target applies it.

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
