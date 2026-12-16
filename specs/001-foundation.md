# SPEC-001 - Foundation, Profiles & Repository

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](../docs/README.md).

## 1. Objective & Scope

Define what RetailSync is, which runtime profile is the reference, how configuration is supplied,
and how the repository is organised. A coding agent that follows SPEC-001 to SPEC-006 in order must
end with the same working system as the reference build.

RetailSync is an inventory CDC demo: a FastAPI app writes retail transactions to PostgreSQL,
Debezium captures them into Kafka, Flink derives stock state, and sinks materialise everything
into a second PostgreSQL that the API reads back.

## 2. Profiles

| Profile | Status | Postgres | Kafka / Schema Registry | Connectors | Flink |
|---|---|---|---|---|---|
| **Neon + Confluent Cloud** | **Reference. Specs describe this by default.** | Two Neon projects (source, target) | Confluent Cloud | Fully managed (`PostgresCdcSourceV2`, `PostgresSink`) | Confluent Cloud for Apache Flink (`confluent/flink-cloud/`) |
| Local self-managed | Optional, secondary | Two Postgres 16 containers | Confluent Platform 7.6.1 in Docker | Self-managed Connect (Debezium 2.5.4, JDBC 10.7.6) | Apache Flink 1.18 in Docker (`confluent/flink/`) |

Rules:

- Anything not marked "local" in a spec applies to the reference profile.
- The two Flink SQL sets are different dialects of the same three jobs and are kept topic for topic
  (`tests/test_flink_cloud.py` enforces matching file names and topics).
- The local profile is not validated against live services in this repository state. Treat it as a
  best-effort alternative; SPEC-006 is the only runbook verified end to end.
- ksqlDB, the Kafka command bus, customer loyalty processing and the UCI dataset ingestion from the
  original lab are removed and must not be reintroduced.

## 3. Architecture

```mermaid
flowchart LR
    UI[Static UI] --> API[FastAPI]
    API -->|atomic tx| SRC[(Neon source)]
    SRC -->|WAL, pgoutput| DBZ[Managed Debezium x2]
    DBZ --> CDC[retailsync.cdc.* topics]
    CDC --> SINK[11 managed replication sinks]
    SINK --> TGT[(Neon target)]
    CDC --> FLINK[3 Flink statements]
    FLINK --> DER[inventory.availability / inventory.low_stock_alerts / replenishment.requests]
    DER --> SERV[2 managed serving sinks]
    SERV --> TGT
    TGT -->|serving reads| API
```

Ownership boundaries (full detail in `docs/architecture.md`):

- FastAPI and the source database own all business writes. Checkout never waits on Kafka or Flink.
- Debezium and the sinks move data; they never compute business rules.
- Flink derives stock state only. Its output never feeds back into source CDC.
- The API reads derived data from the target database and may report it as unavailable.

## 4. Configuration contract

Two git-ignored files hold all configuration. Templates with placeholders are tracked:

| File | Template | Holds |
|---|---|---|
| `.env` | `.env.example` | Neon URLs and public hosts, DB role passwords, Confluent identifiers, Flink API key |
| `infrastructure/.env` | `infrastructure/.env.example` | Kafka bootstrap and API key, Schema Registry URL and key, metrics key, Grafana password |

Rules:

- Real values are never committed, printed, or written into docs. `.gitignore` ignores `.env` and
  `.env.*` but keeps `.env.example` and `**/.env.example` tracked.
- The backend reads `SOURCE_DB_URL` (source, `postgresql+asyncpg://`) and `DATABASE_URL_UNPOOLED`
  (target; `backend/config.py` rewrites it to asyncpg and uses it as the serving database).
  `sslmode` and `channel_binding` query parameters are mapped for asyncpg in `backend/database.py`.
- Scripts read both files: `deploy_managed_connectors.py`, `register_schemas.py` and
  `replenishment_consumer.py` load `infrastructure/.env` and `.env`; `deploy_flink_cloud.py` and
  `setup_neon_db.py` use the root `.env`.
- Neon target connections for the app use the **unpooled** endpoint. Debezium and the sinks need
  direct (non-PgBouncer) endpoints too.
- No service binds `0.0.0.0` on the host. The backend is started with `--host 127.0.0.1`
  (the container image binds inside the container only, as required for port forwarding).

## 5. Repository layout (reference)

```text
backend/                 FastAPI app (app/main.py, routers/, config.py, database.py, models.py)
backend/static/          static pages served by FastAPI: /admin (pipeline demo), /customer (storefront)
db/alembic/              source schema migrations (head: 20261105_04)
db/migrations/           raw SQL: 001 schema, 002 replicated_at, 004 serving, 005 transfers, 006 enum cast
db/seeds/seed.py         deterministic seed
confluent/connectors/    15 connector definitions (source of truth for managed configs)
confluent/flink-cloud/   Flink SQL for Confluent Cloud (reference)
confluent/flink/         Flink SQL for local Apache Flink (optional profile)
confluent/schemas/       generated Schema Registry contracts
confluent/scripts/       deploy_managed_connectors.py, deploy_flink_cloud.py, flink_client.py,
                         register_schemas.py, plus local-profile scripts
confluent/*.sql          01_source_replication_user.sql, 02_target_write_user.sql, verify_*.sql
scripts/                 setup_neon_db.py, neon_e2e_check.py, pipeline_demo_run.py, teardown_cloud.ps1,
                         replenishment_consumer.py, generate_lineage.py, kafka_smoke.py, e2e_validation.py,
                         benchmark.py
infrastructure/          local-profile lifecycle scripts and compose
observability/           Prometheus/Grafana overlay (docs/observability.md)
benchmark_results/       output of scripts/benchmark.py
docs/                    architecture, data model, API and CDC contracts, runbooks, generated lineage
specs/                   these specifications
tests/                   pytest suites (live suites are opt-in)
```

## 6. Functional requirements

- FR-001: A fresh clone plus the templates and SPEC-006 reproduces the reference system.
- FR-002: Scripts are idempotent: re-running provisioning or deployment creates no duplicates.
- FR-003: No script provisions paid Confluent Cloud resources implicitly. Cluster, Flink pool and
  API keys are created manually with the Confluent CLI (SPEC-006), and teardown is explicit.
- FR-004: Source transactions keep working when Kafka, Flink, connectors or the target are down.
- FR-005: Secrets never appear in logs, docs, tests or evidence files.

## 7. Implementation tasks

- [x] Select Neon + Confluent Cloud as the reference profile; keep local Docker as optional.
- [x] Remove ksqlDB, the transform/route lab, the UCI ingestion, and the legacy Flink pipeline.
- [x] Move the reusable Flink REST client to `confluent/scripts/flink_client.py`.
- [x] Track `.env.example` templates and document every variable the code reads.
- [x] Keep the local lifecycle scripts (`infrastructure/scripts/*.sh`) working without Cloud calls.

## 8. Acceptance criteria

- `python -m pytest tests` passes (live suites skipped unless their env flag is set).
- `python scripts/generate_lineage.py --check` exits 0.
- `git status` shows no `.env` file as trackable; both `.env.example` files are tracked.
- No file references a deleted component (`ksql`, `run_flink_sql`, `cloud-snapshot`, `003_transform_*`).

## 9. Dependencies & constraints

Python 3.13 with the repo `.venv`, Node 20+ for the UI build, the Confluent CLI logged in
(`confluent login`) and a Neon account. Docker is needed only for the local profile and the
optional observability overlay. Use `PYTHONIOENCODING=utf-8` on Windows.

## 10. Status

Implemented and verified for the reference profile on 2026-11-25. See SPEC-006 for the result.
