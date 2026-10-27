# Feature Specification: Phase 3 — Confluent Pipeline

**Feature Branch**: `03-confluent-pipeline`

**Created**: 2025-10-21

**Status**: Draft

**Input**: Confluent CDC pipeline: Source PostgreSQL → Debezium CDC Source Connector → Kafka topics → JDBC Sink Connector → Confluent Target PostgreSQL. Plus a parallel Flink branch for stock analytics and low-stock alerts.

---

## User Scenarios & Testing

### User Story 1 — Source changes are mirrored to Confluent Target via Kafka (Priority: P1)

A demo operator sells 5 units. Within seconds the Confluent Target database reflects the same balance change via Debezium → Kafka → JDBC Sink.

**Why this priority**: Core replication correctness. Without this working, Flink analytics and comparison have no meaning.

**Independent Test**: After `POST /api/inventory/sell`, poll `GET /api/comparison` and observe `confluent_target.quantity` converging to `source.quantity` with a measurable `lag_ms`.

**Acceptance Scenarios**:

1. **Given** Debezium connector is running and JDBC Sink is active, **When** `POST /api/inventory/sell` UPDATEs `inventory_balances`, **Then** within 10 seconds `confluent_target.inventory_balances` shows the same `quantity` and `version`.
2. **Given** a restock is applied, **When** Debezium captures the UPDATE, **Then** Confluent Target reflects the new balance.
3. **Given** a new product is INSERTed on source, **When** Debezium publishes to the topic, **Then** the product appears in Confluent Target via JDBC Sink upsert.
4. **Given** a row is DELETEd on source, **When** Debezium emits a tombstone, **Then** JDBC Sink removes the row from Confluent Target.

---

### User Story 2 — Debezium performs an initial snapshot (Priority: P1)

Before live CDC streaming, Debezium performs an initial snapshot of all four tables so the Confluent Target starts from a consistent baseline matching source.

**Why this priority**: Same reasoning as Phase 2 US2 — wrong snapshot = wrong cumulative totals forever.

**Independent Test**: After snapshot completes and before new transactions, `GET /api/comparison` shows `confluent_target.quantity == source.quantity` for all 600 rows.

**Acceptance Scenarios**:

1. **Given** seed has run, **When** Debezium initial snapshot completes, **Then** all four tables in Confluent Target match source exactly.
2. **Given** snapshot is in progress, **When** new changes arrive, **Then** they are buffered in Kafka and applied after snapshot — no data loss.

---

### User Story 3 — Flink computes real-time stock availability from the movement stream (Priority: P2)

A real-time analytics consumer reads `inventory.movements` Kafka topic events and aggregates `SUM(quantity_delta)` per `(store_id, product_id)` to produce a live `available_quantity` view — without reading from the PostgreSQL source directly.

**Why this priority**: This demonstrates Kafka transactions → Flink aggregation → materialized availability.

**Independent Test**: After seeding with bootstrap events and running 5 sell transactions, Flink's output shows `available_quantity` matching `source.quantity` for the affected rows.

**Acceptance Scenarios**:

1. **Given** Flink SQL job is running and bootstrap opening-balance events have been published, **When** 5 sell transactions are processed, **Then** Flink's aggregated `available_quantity` equals `source.quantity` for those products and stores.
2. **Given** Flink reads `inventory.movements` topic, **When** a `restock` event arrives, **Then** `available_quantity` increases by the restock `quantity_delta`.
3. **Given** Flink reads the stream, **When** a `transfer_out` event arrives, **Then** `available_quantity` decreases for the source store and increases for the destination store.
4. **Given** Flink job is bootstrapped with opening balances, **When** a new sell causes `available_quantity < low_stock_threshold`, **Then** a low-stock alert event is emitted to the `inventory.alerts` Kafka topic.

---

### User Story 4 — Flink emits low-stock alerts (Priority: P2)

When Flink's running total for a `(store_id, product_id)` falls below a configurable threshold (default: 20 units), it publishes a low-stock alert event.

**Why this priority**: Demonstrates the value of stream processing on top of raw CDC data.

**Independent Test**: Set threshold to 50 units. Run sells until stock drops below 50. Verify `inventory.alerts` topic contains an alert event with correct store, product, and current quantity.

**Acceptance Scenarios**:

1. **Given** a product has `available_quantity=55` and threshold=50, **When** a sell of 10 units arrives, **Then** an alert event is published with `alert_type=low_stock`, `current_quantity=45`.
2. **Given** a low-stock alert was already fired, **When** a restock raises quantity above threshold, **Then** a `stock_recovered` event is published.
3. **Given** quantity is already below threshold at startup (from opening balance), **When** Flink starts, **Then** it fires an alert on bootstrap without requiring a new transaction.

---

### User Story 5 — JDBC Sink handles all DML types correctly (Priority: P2)

The JDBC Sink connector must upsert on INSERT/UPDATE and delete on DELETE without duplicating rows or losing the correct final state.

**Independent Test**: Insert a product on source → verify it appears in Confluent Target. Update a balance → verify the updated row. Delete a movement row → verify it's gone.

**Acceptance Scenarios**:

1. **Given** JDBC Sink is configured with upsert mode and primary key fields, **When** an INSERT event arrives, **Then** the row is created in Confluent Target.
2. **Given** an UPDATE event, **Then** the existing row is updated (not duplicated).
3. **Given** a DELETE event (tombstone), **Then** the row is removed from Confluent Target.

---

### User Story 6 — Confluent pipeline recovers from connector restart (Priority: P3)

If the Debezium connector is restarted, it resumes from its last committed Kafka offset — no transactions are skipped or duplicated.

**Independent Test**: Pause Debezium → run 10 transactions → restart connector → verify all 10 appear in Confluent Target.

**Acceptance Scenarios**:

1. **Given** Debezium is paused, **When** 10 transactions are written and Debezium is restarted, **Then** all 10 appear in Confluent Target without duplicates.
2. **Given** JDBC Sink uses at-least-once delivery, **When** a duplicate event arrives, **Then** the upsert key constraint ensures idempotent application.

---

### Edge Cases

- What if Kafka topic `inventory.inventory_balances` has a compaction policy that removes old versions? → Use log compaction (key = `(store_id, product_id)`) to retain latest state; Flink reads the full log on restart.
- What if Flink has no bootstrap event for opening balance? → Flink will compute wrong totals from movements alone; must publish opening-balance events to `inventory.movements` topic before going live.
- What if JDBC Sink is missing an upsert key configuration? → Sink will throw on UPDATE events; must configure `pk.fields` and `insert.mode=upsert`.
- What if Confluent Cloud connectors cannot reach `localhost` PostgreSQL? → Use Docker network hostname; for Confluent Cloud, use public/accessible host — document this constraint.
- What if the Debezium replication slot already exists? → Reuse the configured `debezium_slot` and verify its plugin and ownership before startup.

---

## Requirements

### Functional Requirements

- **FR-201**: A Debezium PostgreSQL CDC Source Connector V2 MUST be configured against the source DB using replication slot `debezium_slot` and publication `debezium_pub`.
- **FR-202**: Debezium MUST be configured for `snapshot.mode=initial` to capture existing data before streaming changes.
- **FR-203**: Debezium MUST publish changes for all four tables to Kafka topics: `inventory.products`, `inventory.stores`, `inventory.inventory_balances`, `inventory.inventory_movements`.
- **FR-204**: A JDBC Sink Connector MUST consume `inventory.products`, `inventory.stores`, `inventory.inventory_balances`, `inventory.inventory_movements` topics and upsert into Confluent Target PostgreSQL.
- **FR-205**: JDBC Sink MUST be configured with `insert.mode=upsert` and correct `pk.fields` per table.
- **FR-206**: JDBC Sink MUST handle tombstone records (DELETE events) by deleting the corresponding row in Confluent Target.
- **FR-207**: A Flink SQL job MUST consume `inventory.inventory_movements` topic and maintain a running `SUM(quantity_delta)` keyed by `(store_id, product_id)`.
- **FR-208**: Flink MUST be bootstrapped with opening-balance events published to `inventory.movements` before processing live transactions.
- **FR-209**: Flink MUST publish low-stock alert events to `inventory.alerts` topic when `available_quantity < threshold` (configurable, default 20).
- **FR-210**: Flink MUST publish stock-recovered events to `inventory.alerts` when quantity rises back above threshold.
- **FR-211**: The `GET /api/comparison` endpoint MUST return a non-null `confluent_target` section with `quantity`, `version`, `updated_at`, and `lag_ms` once the JDBC Sink is active.
- **FR-212**: The Flink branch MUST run parallel to the JDBC Sink replication path and MUST NOT be on the write path to Confluent Target — analytics must not add latency to replication measurement.

### Key Entities (configuration artefacts)

- **Debezium Connector Config**: JSON config for Confluent Connect (or self-hosted), pointing to source DB, replication slot, tables.
- **JDBC Sink Connector Config**: JSON config with topic-to-table mapping, upsert mode, pk fields, connection to Confluent Target.
- **Kafka Topics**: `inventory.products`, `inventory.stores`, `inventory.inventory_balances`, `inventory.inventory_movements`, `inventory.alerts`.
- **Flink SQL Job**: Aggregation query on `inventory_movements` stream + low-stock CEP (Complex Event Processing) rule.
- **Bootstrap Event Producer**: Script to publish opening-balance events as synthetic movement rows at startup.

---

## Success Criteria

- **SC-201**: Within 10 seconds of a `POST /api/inventory/sell`, `GET /api/comparison` shows `confluent_target.quantity` matching `source.quantity`.
- **SC-202**: `confluent_target.lag_ms` is consistently below 5000 ms under single-transaction load (Kafka adds latency vs. direct CDC).
- **SC-203**: After Debezium initial snapshot, all 600 balance rows in Confluent Target match source.
- **SC-204**: Flink `available_quantity` matches `source.quantity` for all rows after bootstrap + 10 test transactions.
- **SC-205**: A low-stock alert appears in `inventory.alerts` topic within 5 seconds of a qualifying sell.
- **SC-206**: Restarting the Debezium connector and running 10 transactions results in all 10 appearing in Confluent Target without duplicates.

---

## Assumptions

- Confluent Platform (local Docker) or Confluent Cloud is available with Kafka, Connect, and Schema Registry.
- Debezium PostgreSQL CDC Source Connector V2 supports PostgreSQL 16 with `pgoutput`.
- Flink is available via Confluent Cloud (Flink for Confluent) or self-hosted Apache Flink connected to Kafka.
- The Confluent Target schema is pre-created by `001_schema.sql` before any connector is started.
- JDBC Sink Connector version supports PostgreSQL upsert mode with conflict resolution.
- Opening-balance bootstrap events are published before any live transaction begins — this is an operational procedure, not an automated system action.
- The Flink branch does NOT write back to Confluent Target — it only produces to `inventory.alerts` topic and an internal Flink state store.
