# RetailSync — Retail data synchronization demo

RetailSync demonstrates a retail transaction pipeline built with FastAPI, PostgreSQL, and Confluent Cloud. Debezium captures committed database changes into Kafka, JDBC sinks replicate them to a target database, and Flink SQL computes inventory availability, low-stock alerts, and replenishment requests.

## Repository scope

This repository contains the application, user interfaces, database migrations, supporting scripts, and design documentation. The `confluent/` directory is maintained separately, ignored by Git, and excluded from GitHub clones. That deployment bundle contains connector configurations, Flink SQL, Avro schemas, deployment scripts, and cloud snapshots.

Running the complete pipeline requires an existing Confluent deployment or a separate `confluent/` bundle compatible with the application version. Runbook commands that reference this directory require that bundle. See the [documentation guide](docs/README.md).

## Architecture

```mermaid
flowchart LR
    UI[Customer / Admin UI] --> API[FastAPI]
    API -->|Transaction| SRC[(Source PostgreSQL)]
    SRC -->|WAL| DBZ[Debezium]
    DBZ --> K[Kafka CDC topics]
    K --> JDBC[JDBC sink]
    JDBC --> TGT[(Target PostgreSQL)]
    K --> FLINK[Flink SQL]
    FLINK --> DERIVED[Availability / Low stock / Replenishment]
    DERIVED --> SINK[Serving sinks]
    SINK --> TGT
    TGT -->|Replicated data reads| API
```

Writes commit to the source database. Replication and Flink processing happen asynchronously, so the dashboard can show a delay between copies.

## Features

- Manage products, customers, stores, and inventory.
- Create and complete sales, returns, restocks, and stock transfers.
- Compare source inventory, replica inventory, and Flink results on the dashboard.
- Process Kafka replenishment requests with a separate consumer.
- Collect metrics and run benchmarks using the included scripts.

## Run the application with prepared databases

Use Python 3.11 and PostgreSQL with the RetailSync schema. See [Neon setup](docs/neon-setup.md) for database preparation and the [data model](docs/data-model.md) for schema details.

Run these commands from the repository root in PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend\requirements.txt
Copy-Item .env.example .env
```

Set the database connections in `.env` before starting the application:

| Variable | Purpose |
|---|---|
| `SOURCE_DB_URL` | Source database, using a `postgresql+asyncpg://...` URL |
| `SERVING_DB_URL` | Target database containing replica and serving tables |
| `DATABASE_URL_UNPOOLED` | When set, overrides `SERVING_DB_URL` in the application |

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

| Interface | Address |
|---|---|
| Customer storefront | http://127.0.0.1:8000/customer |
| Pipeline dashboard | http://127.0.0.1:8000/admin |
| API documentation | http://127.0.0.1:8000/docs |

The UI uses HTML, CSS, and JavaScript in `backend/static/`; no Node build is required. The dashboard needs the target database and an active pipeline to display all three copies. Starting the API does not provision Kafka, connectors, or Flink.

## Check an existing pipeline

Install the Kafka dependencies before running the consumer or Kafka tools:

```powershell
.\.venv\Scripts\python.exe -m pip install -r scripts\requirements-kafka.txt
.\.venv\Scripts\python.exe scripts\pipeline_demo_run.py
```

Run the check against a demo environment: it may create transactions to measure convergence. Kafka and Schema Registry variables are documented in `.env.example` and [Confluent Cloud setup](docs/confluent-cloud-setup.md).

To process replenishment requests automatically, run this command in a separate terminal:

```powershell
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance
```

The `--auto-advance` option automatically ships and receives transfers. Omit it to manage those steps through the API.

## Documentation

| Topic | Document |
|---|---|
| Scope, prerequisites, and reading order | [Documentation guide](docs/README.md) |
| System architecture | [Architecture](docs/architecture.md) |
| Database and API | [Data model](docs/data-model.md), [API contracts](docs/api-contracts.md) |
| CDC event contracts | [CDC contracts](docs/cdc-contracts.md) |
| Reference data flow | [Data lineage](docs/data-lineage.md) |
| Demonstration and presentation | [Demo runbook](docs/demo-runbook.md), [Presentation script](docs/presentation-script.md) |
| Metrics and benchmarks | [Observability](docs/observability.md) |
| Specifications and reference results | [Specs](specs/README.md) |

## Tests and clone limitations

The `tests/` directory includes application, database integration, and pipeline checks. Tests that read connector configurations or Flink SQL, or validate lineage, require the separate `confluent/` bundle. A GitHub clone alone is therefore insufficient to run the entire suite. Live tests also require the corresponding databases and services to be configured.

Commands in `infrastructure/scripts/`, the Confluent Compose configuration, and `scripts/generate_lineage.py` may also depend on the separate bundle. `docs/data-lineage.md` is a previously generated reference, not evidence that the pipeline is currently running. Measurements recorded in the specs apply to the environment and date stated there.

## Repository layout

```text
backend/            FastAPI, business logic, and user interfaces
db/                 Migrations and seed data
scripts/            Database, demo, consumer, benchmark, and lifecycle tools
infrastructure/     Supporting scripts for the local environment
observability/      Prometheus and Grafana configuration
benchmark_results/  Benchmark reports
docs/               Guides and design documentation
specs/              Deployment and validation specifications
tests/              Test suite
```

Keep `.env`, credentials, and the separate deployment bundle out of Git. Removing `confluent/` from the current version does not remove earlier copies from Git history.
