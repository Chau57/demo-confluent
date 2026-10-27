---
description: "Task list for Phase 3 — Confluent Pipeline"
---

# Tasks: Phase 3 — Confluent Pipeline

> **Status (verified 2026-10-22, local Docker Desktop):** every `[x]` below was re-checked by actually running it on this machine; the earlier ticks were not reliable and have been reset. Where the implementation differs from the original task text, a **Verified** note says what was really done. Items still not proven are left `[ ]`.
>
> Two connector fixes were needed to make it work: Debezium 2.5.4 rejects `delete.handling.mode=tombstone` (use `none`), and the JDBC sinks need `?stringtype=unspecified` on the JDBC URL (enum/uuid/timestamptz columns). Debezium also cannot auto-create a publication as `debezium_user`, so `debezium_pub` is created in `01_source_replication_user.sql`.

**Input**: `specs/03-confluent-pipeline/spec.md` + `specs/03-confluent-pipeline/plan.md`

**Prerequisites**: Phase 1 Definition of Done must be met. Source DB seeded. Confluent Platform or Cloud access confirmed.

---

## Phase 1: Setup (Environment & Scaffolding)

**Purpose**: Create `confluent/` directory, `docker-compose.confluent.yml`, and placeholder configs.

- [x] T201 Create `confluent/` directory structure: `connectors/`, `flink/`, `scripts/`
- [x] T202 [P] Create `docker-compose.confluent.yml` — per plan.md skeleton: zookeeper, kafka (cp-kafka:7.6.1), schema-registry (cp-schema-registry:7.6.1), connect (cp-kafka-connect:7.6.1 with Debezium + JDBC plugins), flink-jobmanager (flink:1.18), flink-taskmanager; all on `retail-net` network defined in base docker-compose.yml; connector worker env vars for Avro converters + Schema Registry URL
- [x] T203 [P] Create `confluent/README.md` — document: local Confluent Platform setup vs Cloud; connector plugin install steps; how to register connectors; how to run Flink jobs; bootstrap producer instructions
- [x] T204 [P] Add `DEBEZIUM_PASS`, `CDC_CONFLUENT_WRITER_PASS`, `KAFKA_BOOTSTRAP`, `SCHEMA_REGISTRY_URL` placeholder entries to `.env.example`

**Checkpoint**: `docker compose -f docker-compose.yml -f docker-compose.confluent.yml up -d` starts Kafka stack. Kafka container passes healthcheck. Connect REST API responds at `http://localhost:8083`.

---

## Phase 2: Database Prerequisites (DDL)

**Purpose**: Create Debezium replication user, publication, and write user for Confluent Target.

**⚠️ CRITICAL**: Run BEFORE starting Debezium connector.

- [x] T205 Create `confluent/01_source_replication_user.sql` — creates `debezium_user` with `LOGIN REPLICATION`; GRANTs `CONNECT`, `USAGE ON SCHEMA public`, `SELECT ON ALL TABLES`; `ALTER DEFAULT PRIVILEGES`; run on source DB; NOTE: different user from `cdc_replication_user` to keep pipelines isolated
- [x] T206 [P] Create `confluent/02_target_write_user.sql` — creates `cdc_confluent_writer` with `LOGIN`; GRANTs write access on Confluent Target DB (port 5434)
- [ ] T207 [P] Create `confluent/scripts/verify_prerequisites.sh` — `psql` commands to confirm debezium_user exists, replication slot `debezium_slot` does NOT exist yet (will be created by connector), and Confluent Target schema is present. **Verified:** only the SQL variant `confluent/verify_prerequisites.sql` was run (OK); the `.sh` was not run.

**Checkpoint**: Both SQL scripts execute without error. Confluent Target has the schema from `001_schema.sql`. No `debezium_slot` exists yet.

---

## Phase 3: User Story 2 — Debezium Connector (Initial Snapshot) (Priority: P1)

**Goal**: Debezium connects, creates `debezium_slot`, runs initial snapshot, publishes all 4 tables to Kafka.

**Independent Test**: After snapshot, `kafka-console-consumer --topic inventory.inventory_balances --from-beginning` shows 600 messages.

### Implementation

- [x] T208 Create `confluent/connectors/debezium-source.json` — per plan.md; hostname `retail-source-db`; user `debezium_user`; password `${DEBEZIUM_PASS}`; slot `debezium_slot`; publication `debezium_pub`; tables `public.products,public.stores,public.inventory_balances,public.inventory_movements`; `snapshot.mode=initial`; SMT `ExtractNewRecordState`; Avro converters with Schema Registry URL. **Verified (deviations):** `publication.autocreate.mode=disabled` (publication created by T205 SQL); `delete.handling.mode=none` with `drop.tombstones=false` (the `tombstone` value is invalid in Debezium 2.5.4).
- [x] T209 Register Debezium connector via Connect REST API; poll status until `RUNNING`. **Verified:** done with `register_connectors.ps1` (RUNNING, slot `debezium_slot` active). `register_connectors.sh` was not run.
- [x] T210 Verify initial snapshot. **Verified:** topics for all 4 tables exist and the sinks loaded 200/3/600/140 rows into the target. Topic message counts were not counted with a consumer CLI.

**Checkpoint**: All 4 Kafka topics have messages from initial snapshot. `debezium_slot` exists and is active on source. Debezium connector status is RUNNING.

---

## Phase 4: User Story 1 — JDBC Sink (Confluent Target Replication) (Priority: P1)

**Goal**: JDBC Sink connectors upsert Kafka topic messages into Confluent Target. After sink, Confluent Target matches source.

**Independent Test**: `GET /api/comparison` returns non-null `confluent_target` section for all rows.

### Implementation

- [x] T211 Create `confluent/connectors/jdbc-sink-products.json` — upsert mode; `pk.fields=product_id`; topic `inventory.products`; table `products`; `delete.enabled=true`; Avro converters
- [x] T212 [P] Create `confluent/connectors/jdbc-sink-stores.json` — upsert mode; `pk.fields=store_id`; topic `inventory.stores`
- [x] T213 [P] Create `confluent/connectors/jdbc-sink-balances.json` — upsert mode; `pk.fields=store_id,product_id`; topic `inventory.inventory_balances`; `delete.enabled=true` — most critical for comparison
- [x] T214 [P] Create `confluent/connectors/jdbc-sink-movements.json` — upsert mode; `pk.fields=movement_id`; topic `inventory.inventory_movements`; `delete.enabled=true`
- [x] T215 Register all JDBC Sink connectors; verify all 4 show `state: RUNNING`. **Verified** via `register_connectors.ps1` after adding `?stringtype=unspecified` to each `connection.url`; all 4 tasks RUNNING.
- [x] T216 Verify Confluent Target populated. **Verified:** 200 products / 3 stores / 600 balances / 140 movements; `verify_replication.sql` checksums identical to source; `GET /api/comparison` returns `confluent_target` for all rows.

**Checkpoint**: Confluent Target has complete data. `GET /api/comparison` shows `confluent_target.quantity` matching `source.quantity` for all 600 rows.

---

## Phase 5: User Story 1 — Live Replication Verification (Priority: P1)

**Goal**: Sell → Confluent Target syncs within 10 seconds.

- [x] T217 Manual live replication test. **Verified** (`run_replication_tests.ps1 -Test sell`): matched in 0.85 s, `lag_ms`=707.
- [x] T218 [P] Manual restock and transfer tests. **Verified:** restock matched in 0.45 s (`lag_ms` 256); transfer from/to rows matched in 0.22 s / 0 s (`lag_ms` 190).

**Checkpoint**: All operation types replicate to Confluent Target. `confluent_target.lag_ms` < 5000 ms under single-transaction load.

---

## Phase 6: User Story 3 — Flink Bootstrap Producer (Priority: P2)

**Goal**: Publish opening balances so Flink's `available_quantity` starts equal to the source.

**⚠️ CRITICAL**: Bootstrap MUST run BEFORE the Flink jobs start, and only once.

**Design change (verified):** the original plan wrote JSON events into `inventory.inventory_movements`. That topic is Avro, produced by Debezium and consumed by the JDBC sink, so JSON records there would break both. The source also already has 140 movements, so a plain `balance` opening would double count. Instead the script publishes to a **separate JSON topic `inventory.opening_balances`** with `opening_quantity = balance − SUM(movement deltas)`, and Flink adds both streams.

- [x] T219 Create `confluent/scripts/bootstrap_flink.py` — reads `inventory_balances` and movements from source; publishes one record per (store, product) to `inventory.opening_balances`; refuses to run if the topic already has records (prevents double counting).
- [x] T220 Create `confluent/scripts/requirements.txt` — `psycopg2-binary==2.9.13`, `kafka-python==3.0.11`, `python-dotenv==1.2.4` (the old pins did not fit Python 3.14).
- [x] T221 Run bootstrap producer. **Verified:** "Published 600 records to 'inventory.opening_balances'".

**Checkpoint**: 600 records in `inventory.opening_balances`. Re-running is blocked by the non-empty-topic guard (not idempotent by key).

---

## Phase 7: User Story 3 — Flink Stock Availability Job (Priority: P2)

**Goal**: Flink computes `available_quantity` per `(store_id, product_id)` = opening balance + `SUM(quantity_delta)` from the movements stream.

**Prerequisite (verified):** the stock `flink:1.18` image has no Kafka or Avro connector. Download `flink-sql-connector-kafka-3.1.0-1.18.jar` and `flink-sql-avro-confluent-registry-1.18.1.jar` into `confluent/flink/lib/` (gitignored); `docker-compose.confluent.yml` mounts them into `/opt/flink/lib`. See `confluent/README.md`.

- [x] T222 Create `confluent/flink/stock_availability.sql` — Avro (`avro-confluent`) source for movements, JSON source for `inventory.opening_balances`, `UNION ALL`, `SUM(delta)` grouped by store+product, `upsert-kafka` sink. UUIDs and timestamps are read as STRING because Debezium writes them as Avro strings.
- [x] T223 Deploy Flink job. **Verified:** `deploy_flink_jobs.ps1` → job `insert-into_…stock_availability` RUNNING (Flink UI at `http://localhost:8082`). `deploy_flink_jobs.sh` was not run.
- [x] T224 Verify Flink availability. **Verified:** consumed `inventory.availability`; 600 keys, 0 mismatches vs `inventory_balances.quantity`. Re-checked after live sells and after the pause/resume test: still 0 mismatches.

**Checkpoint**: Flink job RUNNING. `inventory.availability` topic has 600 rows. `available_quantity` values match source after bootstrap + initial snapshot.

---

## Phase 8: User Story 4 — Flink Low-Stock Alerts (Priority: P2)

**Goal**: Flink emits low-stock alerts when `available_quantity < 20`.

- [x] T225 Create `confluent/flink/low_stock_alerts.sql` — reads `inventory.availability`, emits to `inventory.alerts`; `low_stock` when `< 20`, `stock_recovered` when 20–25.
- [x] T226 Deploy low-stock alert job. **Verified:** job `insert-into_…inventory_alerts_sink` RUNNING.
- [x] T227 Test low-stock alert. **Verified:** sell took one item from 87 to 19; `inventory.alerts` got `low_stock` with correct store/product, `current_qty`=19, `threshold`=20. **Not measured:** the 5-second latency target (the alert was present at the first read, but no timer was run).

**Checkpoint**: `low_stock` verified. `stock_recovered` verified once (restock 18 → 23 emitted `stock_recovered`, `current_qty`=23).

**Known limitation:** `stock_recovered` only fires when quantity lands in 20–25. Above 25 the row falls out of the `WHERE` filter, and `upsert-kafka` writes a **tombstone** (null value) to `inventory.alerts`. Consumers of that topic must tolerate null values.

---

## Phase 9: User Story 5+6 — DML Coverage & Connector Recovery (Priority: P2/P3)

- [x] T228 Full DML test. **Verified** (`-Test dml`): INSERT replicated in 0.53 s, UPDATE in 0.47 s, DELETE (row removed from target) in 0.89 s.
- [x] T229 Connector restart test. **Verified** (`-Test outage-sells` / `outage-verify`): with Debezium paused, 10 sells left all 10 targets stale; after resume all 10 matched quantity and version (slowest 0.67 s); checksums identical afterwards.
- [x] T230 Document test results in `confluent/README.md`.

**Checkpoint: Phase 3 verified on local Docker (2026-10-22).**

- [x] Debezium connector RUNNING, slot `debezium_slot` active
- [x] Debezium initial snapshot: all 4 tables loaded
- [x] All 4 JDBC Sink connectors RUNNING
- [x] Confluent Target: 200/3/600/140 rows matching source (checksums identical)
- [x] Live: sell/restock/transfer/DML replicate in under 1 s (`lag_ms` ≤ 707)
- [x] Bootstrap producer published 600 opening-balance records
- [x] Flink stock_availability RUNNING, 600 rows, 0 mismatches vs source
- [x] Low-stock alert and `stock_recovered` fire correctly
- [x] Connector pause/resume: 10 transactions recovered, checksums identical
- [x] `GET /api/comparison`: 600 of 600 rows `in_sync` after idle
- [ ] No credentials hardcoded — `register_connectors.ps1` still falls back to the literal `retail_pass` when `.env` has no value; `docker-compose*.yml` images are from Docker Hub, not the Red Hat registry required by `security.md` (not changed, needs a decision)

---

## Dependencies & Execution Order

- **Setup (T201–T204)**: No dependencies — start immediately.
- **DDL (T205–T207)**: Depends on Confluent Target DB being up (Phase 1).
- **Debezium (T208–T210)**: Depends on DDL + Kafka stack running.
- **JDBC Sinks (T211–T216)**: Depends on T208 (Debezium must publish schema to Schema Registry first).
- **Live verification (T217–T218)**: Depends on T215 (all sinks running).
- **Bootstrap (T219–T221)**: Depends on Kafka running; must complete BEFORE Flink jobs start.
- **Flink availability (T222–T224)**: Depends on T221 (bootstrap complete).
- **Flink alerts (T225–T227)**: Depends on T223 (availability job running).
- **DML + Recovery (T228–T230)**: Depends on T217.

### Parallel Opportunities

- T202, T203, T204 (setup files) — parallel.
- T205, T206 (DDL scripts) — parallel (different DBs).
- T211, T212, T213, T214 (JDBC Sink configs) — all parallel.
- T217, T218 (live verification tests) — parallel.

---

## Notes

- Confluent image versions are pinned to `7.6.1` in `docker-compose.confluent.yml` — do not use `latest`.
- Debezium plugin must be installed in the Connect container image — either use a custom image with `confluent-hub install debezium/debezium-connector-postgresql:latest` baked in, or mount the plugin jar.
- If using Confluent Cloud instead of local, T202 (docker-compose.confluent.yml) is not needed — replace with Confluent Cloud connector creation via UI or `confluent` CLI.
- The `bootstrap_flink.py` script uses epoch timestamps for bootstrap events so Flink's event-time watermark always places them before live events.
