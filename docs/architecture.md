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
    K --> FR[Flink replenishment]
    FI --> DK[(Derived Kafka topics)]
    FL --> DK
    FR --> RQ[(replenishment.requests)]
    DK --> SW[Idempotent serving sink]
    SW --> SERV[(PostgreSQL serving)]
    SERV -->|eventual reads| API
```

`replenishment.requests` is drawn separately because it has no serving sink. It is read by
`scripts/replenishment_consumer.py`. See
[Stock transfers and replenishment](#stock-transfers-and-replenishment).

## Ownership and consistency

| Data | Authoritative writer | Consistency | CDC input |
|---|---|---|---|
| Catalog, customers, orders, returns, inventory, restocks | FastAPI transaction | Strong/ACID | Yes, explicit allowlist |
| Stores and distribution centers (`stores.node_type`), stock transfers | FastAPI transaction | Strong/ACID | Yes, explicit allowlist |
| Replica tables | JDBC Sink | Eventual | No |
| Inventory availability and alerts | Flink, via serving sink | Eventual | No |
| Loyalty totals, tiers, and point history | Flink, via serving sink | Eventual | No |
| Replenishment requests (`replenishment.requests`) | Flink, Kafka topic only | Eventual | No |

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
- Flink computes inventory, loyalty and replenishment outcomes from CDC/upsert state.
- The serving sink materializes Flink outputs without reimplementing analytical rules.
- Replica and serving databases have no CDC publication, preventing feedback loops.

## Stock transfers and replenishment

Stock moves from a distribution center (`stores.node_type = 'DC'`) to a selling store
(`'STORE'`) through `stock_transfers`, which goes `REQUESTED` → `SHIPPED` → `RECEIVED` (or
`REQUESTED` → `CANCELLED`). Transfers are not sales: they carry no price and never create
`sales_orders` rows. Shipping takes stock out of the DC balance and receiving adds it to the
store balance, each in one transaction with the status change. `stock_transfers` is a CDC
table like the others and is replicated by its own JDBC sink.

```mermaid
flowchart LR
    SRC[(source: inventory_balances, stores, products)] -->|Debezium| K[retailsync.cdc.*]
    K --> F[Flink 04_replenishment_requests]
    F -->|upsert by store + product| RQ[replenishment.requests]
    RQ --> CONS[scripts/replenishment_consumer.py]
    CONS -->|Idempotency-Key replen:store:product:version| API[POST /api/transfers]
    API -->|ship / receive change balances| SRC
```

- The Flink job emits one row per `(store, product)` at or below its low-stock threshold while
  the DC still holds stock. `suggested_qty` refills the store to twice its threshold, capped
  by the DC quantity. When the store is replenished the key is retracted with a tombstone.
- Duplicate prevention is a database rule, not a Flink rule: the partial unique index
  `uq_open_transfer_per_store_product` allows one `REQUESTED` or `SHIPPED` transfer per
  destination and product, and a second request returns `TRANSFER_ALREADY_OPEN` (409).
- The loop is closed by data, not by calls: receiving a transfer changes `inventory_balances`,
  CDC carries it to Flink, and the request disappears.
- `scripts/replenishment_consumer.py` is a standalone process, not part of the API, so the API
  stays independent of Kafka. It reads the topic with the Avro deserializer, skips tombstones,
  and calls `POST /api/transfers` with the key `replen:{store}:{product}:{source_version}`, so
  a replay returns the original transfer and a new shortage is a new request. It commits the
  offset only after the call is handled (at-least-once), retries on 5xx or an unreachable API,
  and treats `TRANSFER_ALREADY_OPEN` as done. With `--auto-advance` it also ships and
  receives the transfer, which makes the whole loop visible in a demo. Without it, transfers
  stay `REQUESTED` for a person to ship.
- On Confluent Cloud, do not pre-create the topic. The catalog would infer an append table
  and the upsert `CREATE TABLE IF NOT EXISTS` would then do nothing.

## Current repository reuse and retirement

| Existing component | Direction |
|---|---|
| Async FastAPI, SQLAlchemy, row locks | Reuse and split into domain services |
| PostgreSQL 16 logical WAL configuration | Reuse |
| Debezium/JDBC Avro configuration patterns | Reuse after contract tests |
| Local Apache Flink 1.18 services | Reuse after connector JAR verification |
| Kafka command bus in the HTTP write path | Retire in SPEC-002 |
| App-published `inventory.events` and opening-balance aggregation | Replace with CDC changelog input |
| Transfer operation between stores | Retired. Replaced by DC-to-store `stock_transfers` (see above); there is no store-to-store transfer |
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
