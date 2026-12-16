# SPEC-004 - Flink Stream Processing

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](../docs/README.md).

## 1. Objective & Scope

Use Apache Flink to derive inventory availability, low-stock transitions, and replenishment
requests from committed CDC state. Results are materialized into PostgreSQL serving tables (for
FastAPI reads) or Kafka topics (for downstream consumers).

In scope: the three Flink jobs below, their output topics, serving sinks, and the read APIs that
expose them. Out of scope: the CDC pipeline (SPEC-003) and checkout/restock business rules
(SPEC-002).

Customer loyalty was removed from the demo scope. Flink computes stock state, not points, because
the loyalty logic duplicated the low-stock pattern without showing anything new about Flink.

## 2. Functional Requirements

### 2.1 Inventory availability
- Status is `OUT_OF_STOCK` when quantity <= 0, `LOW_STOCK` when 1 <= quantity <= the product's
  `low_stock_threshold`, and `IN_STOCK` when quantity > threshold. Missing threshold defaults to 10.

### 2.2 Low-stock alerts
- `inventory.low_stock_alerts` is a current-state table keyed by `(store_id, product_id)`
  (`alert_id = store:product`, no version). A row exists while the balance is at or below the
  threshold and is retracted when stock recovers, so repeated low readings update one row
  instead of creating new alerts. `old_status` is NULL because the job reads a CDC changelog
  and does not keep the previous status.
- Status-transition history (for notifications or audit) is out of scope for this job. It needs
  its own job with explicit previous-state handling and an append-only output.

### 2.3 Replenishment requests
- One row per (store, product) where the store is at or below its low-stock threshold and a
  distribution center (DC) has stock > 0. The product, the store and the DC must all be
  `active`, matching the backend's `request_transfer` rules.
- The model assumes a single DC: the output key does not contain the DC id.
- The row is a signal only. The consumer sends the store and product to
  `POST /replenishment/requests`, and the backend recomputes the quantity from authoritative
  stock, so a stale recommendation cannot create an unneeded transfer.
- `suggested_qty = LEAST(2 * threshold - store_quantity, dc_quantity)`.
- When the store is restocked above threshold, or the DC runs out, the key is retracted
  (tombstone).

### 2.4 Derived reads
- Derived outputs are queryable from the serving PostgreSQL database and carry an `as_of`
  timestamp.
- Flink output never feeds back into source CDC. Flink is never in the checkout path.

## 3. Technical Design

### 3.1 Jobs

| # | Job | Inputs (CDC topics) | Output | Cloud file (reference) | Local file (optional) |
|---|-----|---------------------|--------|-----------|-----------|
| 01 | Inventory availability | `inventory_balances`, `products` | `inventory.availability` (upsert) | `confluent/flink-cloud/01_inventory_availability.sql` | `confluent/flink/01_inventory_availability.sql` |
| 02 | Low-stock alerts | `inventory_balances`, `products` | `inventory.low_stock_alerts` (upsert, 7d retention) | `confluent/flink-cloud/02_low_stock_alerts.sql` | `confluent/flink/02_low_stock_alerts.sql` |
| 04 | Replenishment requests | `inventory_balances`, `products`, `stores` | `replenishment.requests` (upsert) | `confluent/flink-cloud/04_replenishment_requests.sql` | `confluent/flink/04_replenishment_requests.sql` |

Job numbering keeps the original `04` (there is no `03`; it was the removed loyalty job).
Confluent Cloud for Apache Flink is the reference runtime; its tables are derived from Schema
Registry and the SQL is its own dialect. Local Apache Flink 1.18 runs the same logic and is optional.
Cloud statement names are `retailsync-<file stem without number>`: `retailsync-inventory-availability`,
`retailsync-low-stock-alerts`, `retailsync-replenishment-requests`.

### 3.1.1 Cloud output tables

`deploy_flink_cloud.py` creates the output tables before the statements:

| Table / topic | Buckets | Changelog | Cleanup |
|---|---|---|---|
| `inventory.availability` | 6 | upsert | compact |
| `inventory.low_stock_alerts` | 1 | upsert | delete, `kafka.retention.time` 7 d |
| `replenishment.requests` | 1 | upsert | compact |

Do not pre-create `replenishment.requests` with `kafka-topics`: Flink would then infer an append
table and the retraction (tombstone) semantics in section 2.3 would be lost. Use
`deploy --recreate-tables` to rebuild the output tables after a SQL change.

### 3.2 Serving sinks

Kafka topic to PostgreSQL table, all upsert, all with `auto.create=false`:

| Topic | Connector config | Table | Status |
|-------|------------------|-------|--------|
| `inventory.availability` | `serving-sink-inventory-availability.json` | `inventory_availability` | Exists |
| `inventory.low_stock_alerts` | `serving-sink-low-stock-alerts.json` | `low_stock_alerts` | Exists |
| `replenishment.requests` | none | none (consumed by `scripts/replenishment_consumer.py`) | By design |

### 3.3 Deployment & lifecycle

Reference (Confluent Cloud), run from the repo root with the root `.env` filled in (SPEC-001):

```powershell
python confluent/scripts/deploy_flink_cloud.py deploy --dry-run          # print statements only
python confluent/scripts/deploy_flink_cloud.py deploy --recreate-tables  # create tables + 3 statements
python confluent/scripts/deploy_flink_cloud.py deploy --only 01_inventory_availability.sql
python confluent/scripts/deploy_flink_cloud.py status
python confluent/scripts/deploy_flink_cloud.py delete
```

The Flink REST client is `confluent/scripts/flink_client.py`; it needs `FLINK_API_KEY/SECRET`,
`CONFLUENT_ORG_ID`, `CONFLUENT_ENVIRONMENT_ID`, `CONFLUENT_FLINK_COMPUTE_POOL_ID` and the provider
and region (SPEC-006). Deploy Flink after the source connectors and before the sinks.

Local (optional): `confluent/scripts/deploy_flink_jobs.sh|.ps1` submits `confluent/flink/*.sql`;
`confluent/scripts/flink_lifecycle.sh` provides jobs overview, savepoint and status; topics come
from `infrastructure/scripts/provision.sh`; connectors from `confluent/scripts/register_connectors.sh|.ps1`.

## 4. Data Contracts

### 4.1 Topics

| Topic | Key | Cleanup | Notes |
|-------|-----|---------|-------|
| `inventory.availability` | `store_id, product_id` | compact | `source_version`, `as_of` |
| `inventory.low_stock_alerts` | `alert_id` (`store:product`) | delete, 7d | current state, `old_status` NULL |
| `replenishment.requests` | `to_store_id, product_id` | compact | `suggested_qty`, `source_dc_id`, `source_version`, `as_of` |

### 4.2 PostgreSQL serving tables

Defined in `db/migrations/004_serving_schema.sql`:
- `inventory_availability` (PK `store_id, product_id`)
- `low_stock_alerts` (PK `alert_id`)

### 4.3 Timestamps
- `as_of` (and `alert_time` in job 02) is set when the row is emitted, not taken from business data.
  - Confluent Cloud (reference): the `$rowtime` pseudo-column of the joined record (Confluent's record timestamp).
  - Local Apache Flink: `CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))` (processing time).
- Consequence: a replayed event re-emits the same business values with a newer `as_of`. Values
  stay the same; only `as_of` moves. Ordering across rows must not rely on `as_of`.

### 4.4 API
- `GET /api/inventory/availability`
- `GET /api/inventory/alerts`

## 5. Implementation Tasks

- [x] Replace opening-balance + delta aggregation with CDC changelog tables.
- [x] Implement inventory status and transition semantics (jobs 01, 02).
- [x] Implement replenishment requests with retraction (job 04).
- [x] Managed PostgreSQL serving sinks for the two serving outputs.
- [x] Add Cloud deployment/status/delete (`deploy_flink_cloud.py`) and local savepoint helpers.
- [x] Test duplicate CDC, out-of-order table updates, restart, and recovery (inventory and alerts).
- [x] Remove customer loyalty: Flink job 03, `customer.loyalty_scores` topic, serving sink,
      `customer_loyalty_accounts` and `loyalty_order_points` tables, `GET /customers/{id}/loyalty`,
      and the admin/UI/test references (Alembic revision `20261105_04_drop_loyalty_serving`).
- [x] Confluent Cloud cleanup of loyalty artifacts: verified 2026-11-25, only the 3 statements
      above exist and no loyalty connector or topic remains.

## 6. Acceptance Criteria & Tests

- Sales and restocks change availability correctly; unchanged low stock does not repeat an alert.
- Replenishment rows are created for low stock with a DC source and are removed on restock.
- Replaying CDC or restarting Flink does not change any availability or alert result. `as_of` may change.

Offline coverage (`tests/test_flink_processing.py`, `tests/test_flink_cloud.py`,
`tests/test_flink_client.py`) checks SQL text, local/cloud file parity and the REST client; it does
not run the jobs. Live proof is `scripts/pipeline_demo_run.py` (SPEC-005): it crosses a low-stock
threshold and requires a `low_stock_alerts` row in the target.

## 7. Dependencies & Constraints

- Depends on SPEC-003 CDC topics (`retailsync.cdc.*`) and SPEC-002 business state.
- Flink jobs must be idempotent through upsert keys and checkpoints.
- Local profile only: take savepoints before any job redeploy (`flink_lifecycle.sh`). On Cloud,
  statements are stateful; use `--recreate-tables` only when the output schema changed.
- The writer may materialize Flink output but must not recompute business rules in the backend.
- A Flink compute pool bills while statements run; stop with `deploy_flink_cloud.py delete` or
  `scripts/teardown_cloud.ps1` when idle.

## 8. Status & Decisions

**Status:** Implemented and verified live on Confluent Cloud (3 statements RUNNING on 2026-11-25).
The local Apache Flink variant is implemented but not validated live in this repository state.

### 8.1 Decisions
1. **Loyalty scope.** Removed from the demo. The `loyalty_tiers` reference table remains in the
   retail core schema and seed data; it is not in CDC and no Flink job reads it.
2. **Alert retention.** 7 days (`retention.ms=604800000`).
3. **`as_of` source.** `$rowtime` on Cloud, `CURRENT_TIMESTAMP` locally (section 4.3).
