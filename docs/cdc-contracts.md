# RetailSync CDC contracts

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

## Topics

| Topic | Source table | Avro key fields | Value/delete contract |
|---|---|---|---|
| `retailsync.cdc.categories` | `categories` | `category_id` | Envelope and tombstone |
| `retailsync.cdc.products` | `products` | `product_id` | Envelope and tombstone |
| `retailsync.cdc.stores` | `stores` | `store_id` | Envelope and tombstone |
| `retailsync.cdc.customers` | `customers` | `customer_id` | Envelope and tombstone |
| `retailsync.cdc.inventory_balances` | `inventory_balances` | `store_id, product_id` | Envelope and tombstone |
| `retailsync.cdc.restocks` | `restocks` | `restock_id` | Envelope and tombstone |
| `retailsync.cdc.stock_transfers` | `stock_transfers` | `transfer_id` | Envelope and tombstone |
| `retailsync.cdc.sales_orders` | `sales_orders` | `order_id` | Envelope and tombstone |
| `retailsync.cdc.sales_order_items` | `sales_order_items` | `order_item_id` | Envelope and tombstone |
| `retailsync.cdc.sales_returns` | `sales_returns` | `return_id` | Envelope and tombstone |
| `retailsync.cdc.sales_return_items` | `sales_return_items` | `return_item_id` | Envelope and tombstone |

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
