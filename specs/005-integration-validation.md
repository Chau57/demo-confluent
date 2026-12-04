# SPEC-005 - Integration, Validation & Demo

## 1. Objective & Scope

Prove the complete RetailSync flow with automated checks and a safe, repeatable demo lifecycle.
No synthetic result may be reported as an observed streaming result; anything not captured is
reported as `not measured`. Reference profile: Neon + Confluent Cloud (SPEC-006).

## 2. Functional Requirements

Validate completed sale, low-stock transition, partial return, restock and stock transfer from
the API through source commit, CDC, target replication, Flink, serving storage and API visibility.
Provide commands to deploy, seed, run scenarios, inspect state and safely clean up.

## 3. Technical Design

Validation tools, from fastest to most complete:

| Tool | Scope | Needs |
|---|---|---|
| `python -m pytest tests -q` | Offline unit, contract and script tests | nothing external |
| `scripts/neon_e2e_check.py` | Writes through the API, then verifies rows in the Neon **source** | backend on `127.0.0.1:8000`, `SOURCE_DB_URL` in `.env` |
| `scripts/pipeline_demo_run.py` | Full pipeline proof (below) | backend on `127.0.0.1:8000`, both Neon URLs in `.env`, connectors + Flink running |
| `scripts/e2e_validation.py` | Timestamped scenarios and evidence file | full stack; see below |
| `scripts/benchmark.py` | Throughput, latency, concurrency and reconciliation scenarios; JSON, CSV and Markdown reports in `benchmark_results/` | running backend; `--dry-run` needs nothing |
| `deploy_managed_connectors.py status`, `deploy_flink_cloud.py status` | Control-plane health | Confluent CLI logged in / Flink key |

### 3.1 `pipeline_demo_run.py` (primary live proof)

Run from the repo root: `python scripts/pipeline_demo_run.py`. It:

1. Counts rows per table in source and target (`sales_orders`, `sales_order_items`, `sales_returns`,
   `sales_return_items`, `restocks`, `stock_transfers`, `inventory_balances`).
2. Through the API: creates and completes an order that crosses a product's low-stock threshold,
   creates/completes a second order, returns one item, restocks the DC (and asserts a direct
   store restock returns `RESTOCK_DC_ONLY`), and (if a DC exists) creates, ships and receives
   a transfer.
3. Polls up to 150 s until source and target counts match for all 7 tables, every
   `inventory_balances` row matches by key, quantity and version (reporting `MISSING`,
   `EXTRA`, `LAGGING`, `AHEAD` or `MISMATCH` otherwise), and a `low_stock_alerts` row exists
   for the product that crossed its threshold. Row counts alone are not accepted as proof.
4. Prints per-table `OK/ERR`, serving table counts, `GET /api/inventory/alerts`, and
   `RESULT: PASS|FAIL`. Exit code 0 only on PASS.

### 3.2 `e2e_validation.py`

Scenarios: `completed_sale`, `low_stock_transition`, `partial_return` (default set), plus
`concurrent_sale`, `duplicate_events`, `throughput_burst` (`--burst N`, max 100) and the disruptive
`connector_restart` and `flink_recovery` (need `--allow-disruptive`). Options: `--scenarios`,
`--timeout`, `--poll`, `--evidence-dir` (default `evidence/`, git-ignored), `--preflight-only`,
`--pushgateway-url` (or `RETAILSYNC_PUSHGATEWAY_URL`) to export measured latencies to a
Prometheus Pushgateway; `not measured` values are never exported.
It reads `RETAILSYNC_API_URL`, `RETAILSYNC_E2E_SOURCE_DB_URL`, `RETAILSYNC_E2E_TARGET_DB_URL`,
`CONNECT_URL` and `KAFKA_BOOTSTRAP`; its defaults target the local profile (`localhost`), so for
Neon + Cloud set the two DB URLs explicitly and expect Kafka/Connect timing probes to be
`not measured` unless reachable. `connector_restart` uses the local Connect REST API and is only
meaningful for the local profile.

### 3.3 Opt-in live pytest flags

| Variable | Enables |
|---|---|
| `RETAILSYNC_TEST_DB_URL` | DB integration tests (`test_retail_integration.py`, `test_stock_transfers.py`, `test_transaction_correctness.py`); needs a migrated, seeded, disposable DB |
| `RETAILSYNC_CDC_LIVE=1` | Docker CDC acceptance test (local profile) |
| `RETAILSYNC_E2E_LIVE=1` | Live scenario tests in `test_integration_validation.py` |
| `RETAILSYNC_E2E_DISRUPTIVE=1` | Restart/recovery scenarios (also needs `RETAILSYNC_E2E_LIVE=1`) |

### 3.4 Benchmark

`python scripts/benchmark.py` runs against a live API: `baseline`, `sustained`, `burst`,
`concurrent_sales`, `competing_stores_dc`, `duplicate_recommendation_replay`, `consumer_restart`,
`connector_recovery`, `dc_inventory_fanout` and `reconciliation`. Options: `--api-url`, `--profile
local|cloud`, `--seed`, `--duration`, `--concurrency`, `--rate-limit`, `--burst-intensity`,
`--scenarios`, `--output-dir` and `--dry-run`. A `--dry-run` only plans the scenarios and
measures nothing; its numbers must not be quoted as performance. Exit code is 0 only when no
scenario failed.

## 4. Data Contracts

Each `e2e_validation.py` scenario records input IDs, expected source/target/derived state,
timeout and observed timestamps (`source_commit`, `cdc_record`, `flink_output`, `replica_visible`,
`serving_visible`). Latencies come only from captured timestamps. No latency envelope is asserted;
envelopes may be defined only after baseline runs.

## 5. Implementation Tasks

- [x] Unit, DB integration, connector, Flink, and API suites.
- [x] Duplicate-event, concurrent-sale, connector-restart and Flink-recovery scenarios.
- [x] Neon + Cloud proof scripts (`neon_e2e_check.py`, `pipeline_demo_run.py`).
- [x] Idempotent deploy scripts and safe teardown with dry-run (`scripts/teardown_cloud.ps1`).
- [x] Live acceptance on the reference profile (section 8).

## 6. Acceptance Criteria & Tests

- `python -m pytest tests -q` passes (about 126 passed, 21 skipped without live flags).
- `python scripts/generate_lineage.py --check` exits 0.
- `deploy_managed_connectors.py status` shows 15 RUNNING; `deploy_flink_cloud.py status` shows 3
  RUNNING statements.
- `python scripts/pipeline_demo_run.py` prints `RESULT: PASS`.
- Interpret failures by row counts, not by DLQ contents (SPEC-003 section 7).
- Tests must not delete unrelated containers, volumes, topics or cloud resources.

## 7. Dependencies & Constraints

Depends on SPEC-001 through SPEC-004 and SPEC-006. CI may run only the offline suite; the release
demo needs the live stack. Live scripts write real orders into the Neon source; use the seeded
demo data only.

## 8. Status & Open Decisions

**Status:** Implemented. Live acceptance on Neon + Confluent Cloud passed on 2026-11-25: four
consecutive `pipeline_demo_run.py` runs reported PASS, with source and target counts equal for all
7 compared tables (for example `sales_orders` 23/23) and low-stock alert rows present. These
numbers were observed at demo volume only. Latency envelopes remain undefined by design. The local
Docker profile has not been re-validated live.
