# RetailSync — Confluent CDC demo

RetailSync demonstrates a complete local change-data-capture pipeline:

```text
PostgreSQL Source → Debezium → Kafka → JDBC Sink → PostgreSQL Target
```

The FastAPI application writes inventory transactions only to the source database. Debezium captures committed WAL changes, Kafka transports them, and JDBC Sink materializes the current state in the Confluent target. Optional Flink jobs provide transformations and low-stock analytics.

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

- Inventory operations commit atomically in the source.
- Debezium and JDBC Sink connectors report `RUNNING`.
- Source and Confluent target quantities and versions converge.
- `/api/comparison/validate` reports all rows in sync.
- Load tests return Confluent max, average, p50, and p95 lag.
- The event bridge updates the browser when Kafka receives a change and when the target applies it.

## Optional Flink path

The Flink jobs consume raw CDC topics and produce transformed topics, stock availability, and low-stock alerts. They do not write the primary inventory state used by the storefront. See [confluent/README.md](confluent/README.md) and [specs/setup-flink-pipeline.md](specs/setup-flink-pipeline.md).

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
