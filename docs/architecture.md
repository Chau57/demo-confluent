# RetailSync architecture

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

The source-of-truth CDC topic and replica contracts are documented in
[`docs/cdc-contracts.md`](cdc-contracts.md). CDC topics use the
`retailsync.cdc.<table>` namespace and do not pass through Flink.

## Context and runtime

RetailSync is a modular retail application backed by PostgreSQL and an asynchronous data
platform. There are two profiles:

- **Reference profile: Neon + Confluent Cloud.** Two Neon Postgres projects (source and
  target), fully managed Debezium and JDBC sink connectors, and Confluent Cloud for Apache
  Flink. It is the profile that is verified end to end and the one the specs describe. Follow
  [`specs/006-neon-confluent-cloud-runbook.md`](../specs/006-neon-confluent-cloud-runbook.md)
  and [`docs/confluent-cloud-setup.md`](confluent-cloud-setup.md). Managed connectors are
  deployed by `confluent/scripts/deploy_managed_connectors.py` and Flink statements by
  `confluent/scripts/deploy_flink_cloud.py`. It needs paid resources and credentials.
- **Optional local profile.** Self-managed Confluent Platform 7.6.1 plus Apache Flink 1.18 in
  Docker. It needs no paid provisioning and lets Connect reach a local PostgreSQL directly. The
  lifecycle scripts under `infrastructure/scripts/` manage only this profile and never call
  Confluent Cloud APIs.

Cloud Flink uses a different SQL dialect than local Flink, so the jobs live in
`confluent/flink-cloud/` and `confluent/flink/`. The two are not interchangeable files.

```mermaid
flowchart LR
    UI[Static HTML/JS] -->|REST| API[FastAPI]
    API -->|ACID transactions| SRC[(PostgreSQL source)]
    SRC -->|WAL / pgoutput| DBZ[Debezium]
    DBZ --> K[(Kafka + Schema Registry)]
    K -->|CDC state| JS[JDBC Sink]
    JS --> REP[(PostgreSQL replica)]
    K --> FI[Flink inventory]
    K --> FR[Flink replenishment]
    FI --> DK[(Derived Kafka topics)]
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
| Replenishment requests (`replenishment.requests`) | Flink, Kafka topic only | Eventual | No |

FastAPI validates stock only against the source database. Checkout, restock, and return lock
source rows and commit without waiting for Kafka, connectors, Flink, or serving storage.
Downstream endpoints expose `as_of`/freshness information and may be stale during outages.

Delivery across CDC and sinks is treated as at-least-once. Correctness comes from stable primary
keys, deterministic business contributions, changelog-aware Flink state, checkpoints, and upsert
sinks. No implementation assumes CDC is append-only or globally ordered across tables.

## Application boundaries

- The frontend talks only to FastAPI.
- FastAPI owns operational writes and source reads; it does not compute derived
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
- Flink computes inventory and replenishment outcomes from CDC/upsert state.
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
    CONS -->|store + product only| API[POST /api/replenishment/requests]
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
  and treats each message as a signal: it sends only the store and product to
  `POST /api/replenishment/requests`. The backend re-reads the store balance, the open
  transfer and the DC balance, then answers `CREATED`, `EXISTING` (an open transfer to resume)
  or `NOT_NEEDED` (store above threshold, or DC out of stock). A stale or replayed
  recommendation therefore cannot create an unneeded transfer, and the quantity is
  `min(2 * threshold - store_quantity, dc_quantity)` from current stock.
- The consumer commits the offset only after the call is handled (at-least-once) and retries
  on 5xx or an unreachable API. With `--auto-advance` it ships and receives the transfer
  using keys derived from the transfer id (`replen-ship:{id}`, `replen-receive:{id}`). If the
  DC lacks stock at ship time (`INSUFFICIENT_STOCK`) the transfer stays open and the message
  is deferred. The next recommendation, for example after the DC is restocked, resumes the
  same transfer instead of being blocked by it. Without `--auto-advance`, transfers stay
  `REQUESTED` for a person to ship.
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
| ksqlDB (movement-based streams, sales analytics) and comparison/transform dashboards | Removed |
| Vanilla static business UI | Keep: one demo UI on port 8000 (`/admin`, `/customer`), no Node build |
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

## Accepted Architectural Trade-offs and Invariants

The following architecture and design decisions were deliberately accepted or deferred with demonstrated rationale:

1. **Demand-Only `REQUESTED` Transfers (F04):**
   A `REQUESTED` stock transfer represents uncommitted replenishment demand, not an inventory reservation. Distribution center stock is decremented atomically upon transitioning to `SHIPPED`. This prevents stale or unfulfilled requests from locking up warehouse stock.
2. **Single Distribution Center Network:**
   The network operates under a single active Distribution Center (DC) supplying multiple retail stores. External restocking is permitted strictly at the DC (`RESTOCK_DC_ONLY`). Store-to-store transfers are prohibited.
3. **Connector Separation (F08):**
   Debezium capture is partitioned into `retailsync-debezium-reference` (categories, products, stores, customers) and `retailsync-debezium-transactions` (balances, orders, order items, returns, return items, restocks, transfers). Connector consolidation is deferred until cloud cost/CFU benchmarks warrant changes.
4. **Flink Stream JOIN Design (F09):**
   Flink joins CDC streams on active status and low-stock thresholds. Optimization of join state fan-out is deferred until live cloud profiling.
5. **Product-Level Inventory Thresholds:**
   Low-stock thresholds are defined per product (`Product.low_stock_threshold`) rather than per-store policy, keeping the Flink processing model transparent and performant.
6. **Customer Loyalty Out-of-Scope:**
   Customer loyalty tiers and points calculations are excluded from real-time stream processing, while core customer storefront functionality is preserved.
7. **Database-Backed Replenishment Recovery:**
   Unfinished transfers (`REQUESTED` / `SHIPPED`) are recoverable directly from authoritative database state independently of new incoming Flink recommendation events.

## Specs

Build order, each with its own spec in [`specs/`](../specs/README.md): 001 foundation, 002 retail
core, 003 CDC replication, 004 Flink processing, 005 integration validation, 006 Neon +
Confluent Cloud runbook. This order avoids building stream processing on unstable tables or
undocumented CDC shapes.
