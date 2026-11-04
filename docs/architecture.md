# RetailSync architecture

The source-of-truth CDC topic and replica contracts are documented in
[`docs/cdc-contracts.md`](cdc-contracts.md). CDC topics use the
`retailsync.cdc.<table>` namespace and do not pass through Flink.

## Context and runtime

RetailSync is a modular retail application backed by PostgreSQL and an asynchronous data
platform. The MVP baseline is local, self-managed Confluent Platform 7.6.1 plus Apache Flink
1.18. This choice reuses the repository's working Docker assets, requires no paid provisioning,
and allows Kafka Connect to reach PostgreSQL directly.

Confluent Cloud is not the default profile. It is an explicit, opt-in profile described in
[`docs/confluent-cloud-setup.md`](confluent-cloud-setup.md): self-managed Connect runs locally
against the Cloud cluster and Schema Registry, and the Flink jobs run in Confluent Cloud for
Apache Flink so that Stream Lineage can link them. Cloud Flink uses a different SQL dialect, so
its jobs live in `confluent/flink-cloud/` next to the local Apache Flink 1.18 jobs in
`confluent/flink/`. The two are not interchangeable files. The local lifecycle scripts still
never call Confluent Cloud APIs; only `confluent/scripts/deploy_flink_cloud.py` does, and only
when run explicitly. The Cloud profile needs paid resources, credentials, and network
reachability.

```mermaid
flowchart LR
    UI[React + TypeScript] -->|REST| API[FastAPI]
    API -->|ACID transactions| SRC[(PostgreSQL source)]
    SRC -->|WAL / pgoutput| DBZ[Debezium]
    DBZ --> K[(Kafka + Schema Registry)]
    K -->|CDC state| JS[JDBC Sink]
    JS --> REP[(PostgreSQL replica)]
    K --> FI[Flink inventory]
    K --> FL[Flink loyalty]
    FI --> DK[(Derived Kafka topics)]
    FL --> DK
    DK --> SW[Idempotent serving sink]
    SW --> SERV[(PostgreSQL serving)]
    SERV -->|eventual reads| API
```

## Ownership and consistency

| Data | Authoritative writer | Consistency | CDC input |
|---|---|---|---|
| Catalog, customers, orders, returns, inventory, restocks | FastAPI transaction | Strong/ACID | Yes, explicit allowlist |
| Replica tables | JDBC Sink | Eventual | No |
| Inventory availability and alerts | Flink, via serving sink | Eventual | No |
| Loyalty totals, tiers, and point history | Flink, via serving sink | Eventual | No |

FastAPI validates stock only against the source database. Checkout, restock, and return lock
source rows and commit without waiting for Kafka, connectors, Flink, or serving storage.
Downstream endpoints expose `as_of`/freshness information and may be stale during outages.

Delivery across CDC and sinks is treated as at-least-once. Correctness comes from stable primary
keys, deterministic business contributions, changelog-aware Flink state, checkpoints, and upsert
sinks. No implementation assumes CDC is append-only or globally ordered across tables.

## Application boundaries

- The frontend talks only to FastAPI.
- FastAPI owns operational writes and source reads; it does not compute loyalty or derived
  inventory status.
- FastAPI routers are transport adapters. Transaction boundaries, row locks, idempotency, and
  inventory state transitions live in backend/app/services.
- backend/app/main.py is the canonical application factory; backend/main.py is retained only as
  a compatibility import during the migration.
- Debezium captures committed source tables from an explicit PostgreSQL publication.
- Kafka distributes CDC records and derived keyed changelogs.
- Python Kafka utilities use Confluent's `confluent-kafka` client. They follow explicit
  delivery confirmation, consumer groups, bounded polling, and deterministic cleanup.
- JDBC Sink replicates source tables independently of Flink.
- Flink computes inventory and loyalty outcomes from CDC/upsert state.
- The serving sink materializes Flink outputs without reimplementing analytical rules.
- Replica and serving databases have no CDC publication, preventing feedback loops.

## Current repository reuse and retirement

| Existing component | Direction |
|---|---|
| Async FastAPI, SQLAlchemy, row locks | Reuse and split into domain services |
| PostgreSQL 16 logical WAL configuration | Reuse |
| Debezium/JDBC Avro configuration patterns | Reuse after contract tests |
| Local Apache Flink 1.18 services | Reuse after connector JAR verification |
| Kafka command bus in the HTTP write path | Retire in SPEC-002 |
| App-published `inventory.events` and opening-balance aggregation | Replace with CDC changelog input |
| Transfer operation | Retire; out of scope |
| ksqlDB movement-based streams and comparison/transform dashboards | Retired |
| ksqlDB sales analytics (`confluent/ksql/01_retail_streams.sql`) | Optional local profile; reads `retailsync.cdc.*` and writes `ksql.*` topics only |
| Vanilla static business UI | Replace with React + TypeScript + Tailwind |
| Raw SQL initialization | Migrate to Alembic before domain expansion |

## Runtime compatibility constraints

- The current broker/Connect/Schema Registry images are 7.6.1; Debezium is 2.5.4 and JDBC
  Connector is 10.7.6. Upgrade them as a tested set, not independently.
- Flink 1.18 mounts Kafka connector 3.1.0-1.18 and Confluent Avro 1.18.1 JARs that are ignored by
  Git. Provisioning must eventually download and checksum these artifacts.
- `ExtractNewRecordState` changes the Debezium envelope and delete/tombstone behavior. Every sink
  must be tested against the exact transformed record shape.
- Composite inventory record keys must remain structured Avro keys for JDBC upsert.
- Confluent Server and Control Center have licensing implications. Local stop/removal is not a
  statement about any cloud resources or billing.

## Deployment and lifecycle

`infrastructure/docker-compose.yml` is the canonical compatibility entry point and includes the
two existing root Compose files. Lifecycle scripts use only that model:

1. `provision.sh` starts local services and idempotently creates baseline topics.
2. `deploy.sh connectors|flink|all` delegates to versioned deployment logic.
3. `status.sh` inspects containers, connectors, Flink jobs, and databases.
4. `destroy.sh` is dry-run by default, requires confirmation to act, and preserves volumes unless
   explicitly requested.

The scripts never invoke Terraform, Confluent Cloud APIs, or delete resources outside this
Compose project.

## Dependency-aware delivery plan

1. Foundation: lock runtime, lifecycle, configuration, ownership, and compatibility tests.
2. Retail core: add Alembic/domain schema and synchronous transactional APIs, then the React UI.
3. CDC replication: finalize topic contracts and prove snapshots, updates, deletes, and recovery.
4. Flink processing: implement changelog-based inventory, then order-level loyalty and serving.
5. Integration: automate four business scenarios, failure/recovery cases, measurements, and demo.

This order avoids building stream processing on unstable tables or undocumented CDC shapes.
