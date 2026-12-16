# RetailSync CDC contracts

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

SPEC-003 replicates source state directly from PostgreSQL to the replica database. Flink,
raw ingestion tables, idempotency bookkeeping, and serving tables are outside this
publication.

## Two wire shapes

| | Reference profile (Neon + Confluent Cloud, managed connectors) | Optional local profile (self-managed Connect) |
|---|---|---|
| Value | Flat row (`after.state.only=true`), no envelope | Full Debezium envelope |
| Delete | Row dropped by the source; replicas do not hard-delete | `op=d` plus tombstone, sink hard-deletes |
| Topic config | `cleanup.policy=delete`, 7-day retention, Avro, `BACKWARD` | One partition, `cleanup.policy=compact`, Avro, `BACKWARD` |
| Slots | `retailsync_ref_slot`, `retailsync_txn_slot` | Same names |

The rest of this file describes the local-profile envelope. For the reference profile see
[`specs/003-cdc-replication.md`](../specs/003-cdc-replication.md). Key fields and table-to-topic
mapping below hold for both profiles.

## Shared wire contract (local profile)

All topics use one partition, `cleanup.policy=compact`, Avro keys and
values, and Schema Registry `BACKWARD` compatibility. Production partition counts may be
raised before first deployment, but a key always hashes to one partition.

Kafka contains the full Debezium PostgreSQL envelope. The value has `before`, `after`,
`source`, `op`, `ts_ms`, and transaction metadata. `op` is `r` for snapshot reads,
`c` for inserts, `u` for updates, and `d` for deletes. `source.snapshot` identifies
snapshot records (including the final snapshot marker) and is false for streaming changes.
A delete has the old row in `before`, a null `after`, and `op=d`; Debezium then emits a
null-valued tombstone with the same key.

Each JDBC sink applies `ExtractNewRecordState` at the consumer boundary. It uses
`insert.mode=upsert`, `pk.mode=record_key`, and `delete.enabled=true`. Thus a repeated
record overwrites the same primary key and a tombstone hard-deletes that key. Sink-side
unwrapping deliberately keeps the governed Kafka contract rich enough for audit consumers.

## Topics (Raw CDC and Derived Streams)

### Raw CDC Topics

| Topic | Source table | Avro key fields | Primary Key Semantics | Changelog & Tombstone Behavior | Target Table Mapping |
|---|---|---|---|---|---|
| `retailsync.cdc.categories` | `categories` | `category_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` with null value tombstone | `categories` |
| `retailsync.cdc.products` | `products` | `product_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` with null value tombstone | `products` |
| `retailsync.cdc.stores` | `stores` | `store_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` with null value tombstone | `stores` |
| `retailsync.cdc.customers` | `customers` | `customer_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` with null value tombstone | `customers` |
| `retailsync.cdc.inventory_balances` | `inventory_balances` | `store_id, product_id` | Composite `(store_id, product_id)` | Upsert on `c`/`u`, delete on `d` with null value tombstone | `inventory_balances` |
| `retailsync.cdc.restocks` | `restocks` | `restock_id` | Single UUID PK | Append/upsert on `c`, delete on `d` | `restocks` |
| `retailsync.cdc.stock_transfers` | `stock_transfers` | `transfer_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` | `stock_transfers` |
| `retailsync.cdc.sales_orders` | `sales_orders` | `order_id` | Single UUID PK | Upsert on `c`/`u`, delete on `d` | `sales_orders` |
| `retailsync.cdc.sales_order_items` | `sales_order_items` | `order_item_id` | Single UUID PK | Append/upsert on `c`, delete on `d` | `sales_order_items` |
| `retailsync.cdc.sales_returns` | `sales_returns` | `return_id` | Single UUID PK | Append/upsert on `c`, delete on `d` | `sales_returns` |
| `retailsync.cdc.sales_return_items` | `sales_return_items` | `return_item_id` | Single UUID PK | Append/upsert on `c`, delete on `d` | `sales_return_items` |

### Derived Flink Processing Topics

| Topic | Producing Flink Job | Avro Key | Value Schema | Primary Key Semantics | Retention & Cleanup | Downstream Target Mapping |
|---|---|---|---|---|---|---|
| `inventory.availability` | Job 01 (`01_inventory_availability.sql`) | `store_id, product_id` | `store_id, product_id, quantity, status, source_version, as_of` | Upsert keyed by `(store_id, product_id)`. Real-time status: `IN_STOCK`, `LOW_STOCK`, `OUT_OF_STOCK`. | `compact`, 7 days | `inventory_availability` |
| `inventory.low_stock_alerts` | Job 02 (`02_low_stock_alerts.sql`) | `alert_id` (`store_id:product_id`) | `alert_id, store_id, product_id, old_status, new_status, quantity, low_stock_threshold, alert_time` | Current-state upsert keyed by `store:product`. When stock rises above threshold, Flink retracts and writes tombstone. | `compact`, 7 days | `low_stock_alerts` |
| `replenishment.requests` | Job 04 (`04_replenishment_requests.sql`) | `to_store_id, product_id` | `to_store_id, product_id, source_dc_id, store_quantity, low_stock_threshold, dc_quantity, suggested_qty, source_version, as_of` | Upsert keyed by `(to_store_id, product_id)`. Emitted when store is low and DC has stock; retracted with tombstone when store is replenished or DC empty. | `compact`, 7 days | Consumed by `scripts/replenishment_consumer.py` |

`categories` and `customers` are justified reference topics: products have a mandatory
category foreign key and orders may reference customers. Replicating them lets an empty target
satisfy its mirror-schema constraints. `loyalty_tiers`, `idempotency_keys`, raw staging
tables, and every serving table are intentionally excluded.

## Recovery and ordering

The named slots (`retailsync_ref_slot`, `retailsync_txn_slot`) and Connect offset topic preserve the WAL position across
connector restarts. Compaction preserves the latest record or tombstone for every key.
Cross-table order is not a contract. Sink retries tolerate short parent/child arrival races;
applications and downstream consumers must converge by primary-key state rather than assume a
global event order.

Run `infrastructure/scripts/deploy.sh connectors` to create roles and deploy, then
`confluent/scripts/cdc_lifecycle.sh status` and
`confluent/scripts/cdc_lifecycle.sh converge 60` to verify. Cleanup is a dry run unless
`cleanup --execute` is supplied; topic deletion additionally requires
`--topics --confirm-topics=delete-retailsync-cdc-topics`.
