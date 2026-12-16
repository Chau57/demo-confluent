# SPEC-003 - Kafka CDC & Database Replication

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](../docs/README.md).

## 1. Objective & Scope

Capture committed rows from 11 source tables with Debezium, publish them to governed Kafka
topics, and replicate them idempotently into the target PostgreSQL database without involving
Flink. Reference profile: Neon + Confluent Cloud with fully managed connectors. The local
self-managed profile is described in section 3.4.

## 2. Functional Requirements

- Initial snapshot and later INSERT/UPDATE/DELETE changes are captured.
- Replicated tables (11): `categories`, `products`, `stores`, `customers` (reference) and
  `inventory_balances`, `restocks`, `stock_transfers`, `sales_orders`, `sales_order_items`,
  `sales_returns`, `sales_return_items` (transactional).
- Connector restarts preserve convergence and composite inventory keys.
- Derived serving tables (`inventory_availability`, `low_stock_alerts`) are never in a Debezium
  publication.
- `loyalty_tiers` and any loyalty table are not replicated.

## 3. Technical Design

### 3.1 Source side (reference profile)

Two managed `PostgresCdcSourceV2` connectors, defined by `confluent/connectors/debezium-*.json`
and translated by `confluent/scripts/deploy_managed_connectors.py`:

| Connector | Slot | Publication | Tables |
|---|---|---|---|
| `retailsync-debezium-reference` | `retailsync_ref_slot` | `retailsync_ref_pub` | categories, products, stores, customers |
| `retailsync-debezium-transactions` | `retailsync_txn_slot` | `retailsync_txn_pub` | inventory_balances, restocks, stock_transfers, sales_orders, sales_order_items, sales_returns, sales_return_items |

Settings that matter and must not be changed without updating the sinks:

- `plugin.name=pgoutput`, `publication.autocreate.mode=disabled` (publications are created by
  `confluent/01_source_replication_user.sql`), `snapshot.mode=initial`.
- `output.data.format=AVRO`, `output.key.format=AVRO`, Schema Registry from the Cloud environment.
- **`after.state.only=true`**: managed sinks have no `ExtractNewRecordState`, so topics carry flat
  rows. This differs from the local profile, where Kafka keeps the Debezium envelope.
- Topic routing: `TopicRegexRouter` with regex `.*\.public\.(.*)` and replacement
  `retailsync.cdc.$1`.
- `heartbeat.interval.ms=10000`. Managed connectors auto-create heartbeat topics named
  `__debezium-heartbeat-<connector-id>.retailsync-ref` and `...-txn`; do not pre-create them.
- Role `debezium_user` (created by `01_source_replication_user.sql`; `GRANT CONNECT` uses the
  current database name, so Neon's `neondb` works).

### 3.2 Sink side (reference profile)

Eleven `PostgresSink` connectors, one per topic: `retailsync-jdbc-sink-<table>` (the file names in
`confluent/connectors/jdbc-sink-*.json` use hyphens, for example `sales-order-items`).
Common settings: `insert.mode=UPSERT`, `pk.mode=record_key`, `delete.enabled=true`,
`auto.create=false`, `auto.evolve=false`, Avro input, role `cdc_confluent_writer`
(`confluent/02_target_write_user.sql`).

The deploy script adds these managed-only settings per sink, because each fixed a verified failure:

| Setting | Reason |
|---|---|
| `fields.whitelist` = the target table's columns | The managed source adds `__deleted`, which the target does not have |
| `TimestampConverter$Value` per timestamp column, format `yyyy-MM-dd'T'HH:mm:ss` | Debezium emits timestamptz as ISO strings; Postgres rejects varchar into timestamptz (42804). Sub-second precision is truncated |
| `errors.tolerance=none`, `auto.restart.on.user.error=true` | A child row can arrive before its parent; stop and retry instead of dropping it |
| `006_target_enum_casts.sql` on the target | Adds a `varchar -> order_status_enum` assignment cast so `sales_orders.status` can be written |

### 3.3 Topics

All CDC topics are `retailsync.cdc.<table>`, 1 partition, replication factor 3 on Confluent Cloud
Basic. Live cleanup policy is `delete` with 7-day retention (`retention.ms=604800000`) because the
sink and Flink read from the log and compaction is not required for correctness. The four tables
`restocks`, `stock_transfers`, `sales_returns` and `sales_return_items` produce no topic until a
first row exists (the source connector creates topics lazily), and the key/value schemas are
registered from `confluent/schemas/*.avsc` by `confluent/scripts/register_schemas.py`. A sink
needs its key schema, so those four sinks are deployed only after one row has been written to each
source table (the validation scripts in SPEC-005 do this).

### 3.4 Local self-managed profile (optional)

Same connector JSON files run unmodified on a self-managed Connect worker: Debezium keeps the
envelope and each JDBC sink unwraps with `ExtractNewRecordState`. Use
`confluent/scripts/register_connectors.sh|.ps1`. Not validated live in this repository state.

### 3.5 Deploy order (reference profile)

1. Source databases ready, roles and publications created (SPEC-006 phases 2-3).
2. Schemas registered, then the 2 source connectors.
3. Flink statements (SPEC-004), so their Schema Registry-derived tables exist.
4. The 11 replication sinks and 2 serving sinks.

## 4. Data Contracts

Table shapes are in `docs/data-model.md`; per-topic keys and fields are in `docs/cdc-contracts.md`
and `confluent/schemas/`. Keys: single-column PK per table; `inventory_balances` uses the composite
`(store_id, product_id)`. The target tables mirror the source columns plus a nullable
`replicated_at` (migration 002).

## 5. Implementation Tasks

- [x] Least-privilege replication and sink roles.
- [x] Two Debezium sources and 11 sink definitions with RetailSync tables/topics.
- [x] Managed-connector translator with plan/deploy/status/delete and secret redaction.
- [x] Schema registration (`register_schemas.py register|check`).
- [x] Offline tests: `tests/test_managed_connectors.py` (15 connectors, SMT/whitelist/enum rules),
      `tests/test_cdc_replication.py`.
- [x] Live validation of the reference profile (SPEC-005, 2026-11-25).

## 6. Acceptance Criteria & Tests

`python confluent/scripts/deploy_managed_connectors.py status` lists 15 connectors, all RUNNING.
`python scripts/pipeline_demo_run.py` reports PASS for the 7 compared tables. Source
mutations appear in Kafka and in the target; restarting a connector causes neither corruption nor
duplicates; lifecycle scripts touch only `retailsync-*` resources.

## 7. Dependencies & Constraints & Known Limitations

Depends on SPEC-001 and the schema from SPEC-002.

- **No cross-topic ordering.** Child rows may reach the target before the parent (FK error 23503 or
  trigger error 23514). The sinks retry; they do not drop.
- **DLQ is not a reliable failure signal.** `dlq-lcc-*` topics are created per sink and can receive
  records for `sales_order_items` and `sales_return_items` during that retry window without data
  loss. Verify with row counts, not DLQ emptiness. Verified only at demo volume.
- `fields.whitelist` drops `__deleted`, so deletes rely on tombstones plus `delete.enabled`.
- Idle replication slots retain WAL on the source: drop `retailsync_ref_slot` and
  `retailsync_txn_slot` when connectors are removed (SPEC-006 teardown).
- Connector-owned names (`connect-lcc-*`, `dlq-lcc-*`, heartbeat topics) cannot be renamed.

## 8. Status & Open Decisions

**Status:** Implemented and verified live (reference profile). No open decisions. `categories` and
`customers` are replicated as justified reference data for target foreign-key convergence.
