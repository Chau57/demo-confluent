# Feature Specification: Phase 4 — Comparison Dashboard & Load Test

**Feature Branch**: `04-comparison-dashboard`

**Created**: 2025-10-21

**Status**: Draft

**Input**: Live comparison of Source vs Confluent Target with lag metrics, correctness validation, and a replay event generator.

---

## User Scenarios & Testing

### User Story 1 — Live lag comparison dashboard (Priority: P1)

A demo audience watches Source and Confluent Target inventory quantities with a replication lag indicator. When the operator sells stock, they see both update in near-real-time.

**Why this priority**: This is the centrepiece of the demo. It is the visual proof that both CDC systems work and can be compared objectively.

**Independent Test**: Open the dashboard while running `POST /api/inventory/sell` every 2 seconds. Verify that both target columns update and `lag_ms` values are displayed.

**Acceptance Scenarios**:

1. **Given** the Confluent CDC pipeline is running, **When** the dashboard loads, **Then** it displays source and target quantities, Confluent lag, and sync status.
2. **Given** a sell reduces source stock by 5, **When** Confluent Target syncs, **Then** its quantity and measured lag update.
3. **Given** the same sell, **When** Confluent Target syncs, **Then** `confluent_qty` updates and `confluent_lag_ms` shows the delay.
4. **Given** source and Confluent target have identical quantity and version, **Then** `in_sync=true` is shown.
5. **Given** a row where a target is behind, **Then** `in_sync=false` is shown with an amber indicator until it catches up.

---

### User Story 2 — Replay event generator (automated load test) (Priority: P1)

The operator triggers a replay of the 10,000 historical sales events from `movements_seed.csv` at a configurable rate (e.g., 100 events/second). Both CDC pipelines are stressed simultaneously, and the dashboard shows how lag evolves under load.

**Why this priority**: Without a load generator, the comparison is only ever single-transaction anecdote. The replay makes the comparison statistically meaningful.

**Independent Test**: Run 500 events at 50/sec; the Confluent target converges and the summary shows its lag statistics.

**Acceptance Scenarios**:

1. **Given** `movements_seed.csv` is loaded, **When** `POST /api/load-test/start {rate: 100, total: 1000}` is called, **Then** 1000 sell events are written to source DB at approximately 100/sec.
2. **Given** load test is running, **When** `GET /api/load-test/status` is polled, **Then** it returns `events_sent`, `events_remaining`, `rate`, and `running: true/false`.
3. **Given** load test completes, **When** `GET /api/load-test/results` is called, **Then** it returns per-pipeline statistics: `max_lag_ms`, `avg_lag_ms`, `p95_lag_ms`, `total_events`, `in_sync_count`.
4. **Given** a load test is running, **When** `POST /api/load-test/stop` is called, **Then** the generator stops immediately and remaining events are abandoned.

---

### User Story 3 — In-sync correctness validation (Priority: P2)

The operator can request a full correctness check across source and Confluent target.

**Why this priority**: Lag is one metric; correctness is another. A CDC system that is fast but occasionally loses a transaction is worse than a slow but correct one.

**Independent Test**: After all transactions settle and 60 seconds of idle time, `GET /api/comparison/validate` returns `discrepancies: []` and `in_sync: true` for all 600 rows.

**Acceptance Scenarios**:

1. **Given** 30 seconds have passed since the last write, **When** validation runs, **Then** it reports row counts and Source-vs-Confluent discrepancies.
2. **Given** a row where Confluent Target is 1 unit behind source, **Then** it appears in the discrepancies list with the difference shown.
3. **Given** all rows match, **Then** response includes `all_in_sync: true` and `discrepancies: []`.

---

### User Story 4 — Flink analytics visible in dashboard (Priority: P2)

The dashboard has a second panel showing Flink's computed `available_quantity` alongside the DB-persisted values, and a live alert feed from `inventory.alerts`.

**Why this priority**: Demonstrates the added value of the Confluent pipeline's Flink layer over raw CDC replication.

**Independent Test**: After a qualifying low-stock event, the alerts panel shows the alert within 5 seconds.

**Acceptance Scenarios**:

1. **Given** Flink is running and has computed availability, **When** the dashboard loads the analytics panel, **Then** `flink_available_qty` is shown next to `source.quantity` for each row.
2. **Given** a sell creates a low-stock alert in `inventory.alerts`, **When** the dashboard polls alerts, **Then** the alert appears in the live feed within 5 seconds with `store_name`, `sku`, `current_qty`, `threshold`.
3. **Given** a restock resolves the alert, **When** the `stock_recovered` event arrives, **Then** the alert is marked resolved in the feed.

---

### User Story 5 — Demo narrative mode (Priority: P3)

The operator can run a scripted demo scenario that automatically performs a sequence of operations (sell → restock → transfer) and narrates what's happening at each step, so non-technical stakeholders can follow along.

**Independent Test**: `POST /api/demo/run {scenario: "full_cycle"}` executes a pre-defined sequence and the dashboard shows each step with a description.

**Acceptance Scenarios**:

1. **Given** scenario `full_cycle` is defined, **When** `POST /api/demo/run` is called, **Then** the sequence executes: sell 10 units → wait for sync → restock 20 → wait for sync → transfer 5 → wait for sync — with each step logged to `GET /api/demo/log`.
2. **Given** the demo log, **When** it is displayed, **Then** each entry shows timestamp, operation type, lag observed on both pipelines, and in_sync status.

---

### Edge Cases

- What if the load test generates duplicate `operation_id`s? → Each replay event gets a fresh UUID — the seed CSV's `operation_id` is the source record's ID, not reused.
- What if source stock hits 0 during replay? → Load test skips the event and logs it as `skipped_insufficient_stock`; does not abort.
- What if one CDC pipeline is down during load test? → Load test continues; missing pipeline shows null lag and growing discrepancy count.
- What if the dashboard polls too frequently? → `GET /api/comparison` is rate-limited to once per second; client-side polling defaults to 2s.
- What if lag is negative (target is ahead of source)? → Impossible by design (targets are read-only), but if clock skew produces it, show as `0 ms` with a warning.

---

## Requirements

### Functional Requirements

- **FR-301**: System MUST provide per-row Source-vs-Confluent comparison with quantity, version, timestamps, and lag.
- **FR-302**: System MUST provide a full Source-vs-Confluent correctness scan.
- **FR-303**: System MUST provide `POST /api/load-test/start` accepting `rate` (events/sec) and `total` (event count) and `dataset` (default: `movements_seed.csv`).
- **FR-304**: System MUST provide `GET /api/load-test/status` returning current load test state.
- **FR-305**: System MUST provide `GET /api/load-test/results` returning lag statistics (max, avg, p95) per pipeline after test completes.
- **FR-306**: System MUST provide `POST /api/load-test/stop` to halt a running test immediately.
- **FR-307**: The load test MUST assign a fresh `operation_id` (UUID4) to each replayed event — never reuse seed CSV operation IDs.
- **FR-308**: The load test MUST skip events where insufficient stock exists at the time of replay and log them as skipped.
- **FR-309**: System MUST provide Confluent lag-history data collected during the most recent load test.
- **FR-310**: The dashboard UI (minimal HTML/JS or Streamlit) MUST auto-refresh the comparison table every 2 seconds.
- **FR-311**: The dashboard MUST display Flink `available_quantity` and live `inventory.alerts` feed (Phase 3 prerequisite).
- **FR-312**: The comparison API MUST query source and target concurrently to minimize measurement bias.
- **FR-313**: System MUST provide `POST /api/demo/run` and `GET /api/demo/log` for the scripted demo scenario (P3, optional for demo day).

### Key Entities

- **ComparisonRow**: `store_id`, `product_id`, `sku`, `store_name`, `source`, `confluent_target`, `in_sync`.
- **LagDataPoint**: `timestamp`, `confluent_lag_ms`, `event_type` — time-series row for lag history.
- **LoadTestResult**: total/skipped events and Confluent max, average, p50, and p95 lag.
- **Alert**: `alert_id`, `store_id`, `product_id`, `alert_type`, `current_qty`, `threshold`, `created_at`, `resolved_at`.

---

## Success Criteria

- **SC-301**: Dashboard renders correctly in a browser and shows live data refreshing every 2 seconds.
- **SC-302**: A load test of 1,000 events at 50 events/sec completes without crashing any service.
- **SC-303**: After load test completes and 60 seconds idle, `GET /api/comparison/validate` returns `all_in_sync: true`.
- **SC-304**: `lag_ms` values are visible and non-null for both pipelines throughout the load test.
- **SC-305**: The dashboard clearly shows Confluent pipeline lag for a non-technical audience.
- **SC-306**: The scripted demo scenario runs end-to-end in under 3 minutes.

---

## Assumptions

- The Confluent pipeline is fully operational before the dashboard phase begins.
- The dashboard is a simple single-page app (lightweight HTML + vanilla JS, or Streamlit) — no React/Vue/SPA build pipeline.
- Lag measurement is based on `updated_at` timestamp comparison across databases — clock skew is assumed negligible (all containers on same host).
- The `movements_seed.csv` replay dataset is available at `data/processed/movements_seed.csv`.
- During load testing, stock may legitimately run out for some products — this is handled by skipping, not aborting.
- Flink `available_quantity` data is fetched from a Kafka consumer / Flink REST API — not from a separate database maintained by Flink.
