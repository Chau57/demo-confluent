# SPEC-004 - Flink Stream Processing

## 1. Objective & Scope

Use Apache Flink to derive inventory availability/low-stock transitions and customer loyalty
points/tiers from committed CDC state, then materialize results for FastAPI reads.

## 2. Functional Requirements

- Inventory status is OUT_OF_STOCK at zero, LOW_STOCK from 1 through the product threshold,
  and IN_STOCK above it. Alerts occur on transitions, not repeated low-stock updates.
- Only completed orders earn one point per 10,000 VND of net eligible order spend. Partial/full
  returns reduce the order contribution. Replays and unrelated CDC updates do not double count.
- Derived outputs are queryable from serving PostgreSQL and never feed back into source CDC.

## 3. Technical Design

Local Apache Flink 1.18 is the baseline. Consume keyed CDC/upsert changelogs rather than the
legacy `inventory.events` delta stream. Inventory is a current-state projection joined with
product thresholds. Loyalty first computes an upserted contribution per order, then sums current
contributions per customer and resolves the tier. Checkpoints protect Flink state; deterministic
keys and upsert sinks provide business idempotency across replay.

## 4. Data Contracts

Outputs are `inventory.availability`, `inventory.low_stock_alerts`, and
`customer.loyalty_scores`. Availability key is `(store_id, product_id)`; loyalty key is
`customer_id`; alerts have a deterministic transition identifier. Values include business state,
source/version timestamps, and `processed_at`. Full schemas will be locked before implementation.

## 5. Implementation Tasks

- [x] Replace opening-balance + delta aggregation with CDC changelog tables.
- [x] Implement inventory status and transition semantics.
- [x] Implement order-level net points, return adjustments, customer totals, and tiers.
- [x] Select and verify a compatible PostgreSQL serving sink.
- [x] Add deployment, upgrade/savepoint, status, and cleanup handling.
- [x] Test duplicate CDC, out-of-order table updates, restart, and recovery.

## 6. Acceptance Criteria & Tests

Sales/restocks change availability correctly; unchanged low stock does not repeat an alert;
completed orders and returns update points/tiers correctly; replay/restart does not double count;
and FastAPI can read materialized results with an `as_of` timestamp.

## 7. Dependencies & Constraints

Depends on SPEC-003 contracts and SPEC-002 business state. Flink is never in the checkout path.
The writer may materialize Flink output but must not recompute analytical business rules.

## 8. Status & Open Decisions

**Status:** Implemented. Point rounding is confirmed as `FLOOR(net_eligible_vnd / 10000.0)`.
Inventory status classifies `OUT_OF_STOCK` (quantity <= 0), `LOW_STOCK` (1 <= quantity <= low_stock_threshold),
and `IN_STOCK` (quantity > low_stock_threshold). Alert retention is governed by topic retention policy
(`retention.ms=604800000`). Serving tables (`inventory_availability`, `customer_loyalty_accounts`,
`low_stock_alerts`, `loyalty_order_points`) are materialized via dedicated JDBC Sink connectors.
