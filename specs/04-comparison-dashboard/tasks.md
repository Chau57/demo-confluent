---
description: "Task list for Phase 4 — Comparison Dashboard & Load Test"
---

# Tasks: Phase 4 — Comparison Dashboard & Load Test

**Input**: `specs/04-comparison-dashboard/spec.md` + `specs/04-comparison-dashboard/plan.md`

**Prerequisites**: Shared backend complete and Confluent pipeline active (including Flink).

---

## Phase 1: Setup

**Purpose**: Dashboard static directory, new backend requirements, Pydantic schemas for new endpoints.

- [x] T301 Create `backend/static/` directory with `.gitkeep` placeholder — FastAPI StaticFiles mount requires the directory to exist
- [x] T302 [P] Add new dependencies to `backend/requirements.txt` — add `aiofiles==23.2.1` (for CSV reading), `statistics` is stdlib; no additional packages needed for vanilla JS dashboard; for Flink alert consumer add `aiokafka==0.10.0`
- [x] T303 [P] Add Pydantic schemas for Confluent target validation, lag history, load-test status/results, and demo logs

**Checkpoint**: `backend/static/` exists. New schemas defined and importable.

---

## Phase 2: Foundational (New Backend Modules)

**Purpose**: In-memory state stores and shared utilities needed by all new routers.

- [x] T304 Create `backend/lag_store.py` with a bounded in-memory history of Confluent lag samples
- [x] T305 [P] Create `backend/load_test_state.py` — module-level singleton dict `_state` tracking: `running`, `test_id`, `events_sent`, `events_skipped`, `total`, `rate`, `started_at`, `results`; functions `start_test(test_id, rate, total)`, `mark_event_sent()`, `mark_event_skipped()`, `stop_test()`, `complete_test(results)`, `get_status()`, `get_results()`; thread-safe via `asyncio.Lock`
- [x] T306 [P] Create `backend/movements_csv.py` — reads `data/processed/movements_seed.csv` once into memory on first call; returns list of dicts with `product_id`, `movement_type`, `quantity_delta`; raises `FileNotFoundError` with helpful message if CSV missing

**Checkpoint**: All three modules import without error. `get_lag_history()` returns empty list. `get_status()` returns `running: false`.

---

## Phase 3: User Story 3 — Comparison Validation Endpoint (Priority: P2)

**Goal**: `GET /api/comparison/validate` runs a full 3-DB scan and returns correctness report.

**Independent Test**: After 60s idle with both CDCs running, `GET /api/comparison/validate` returns `all_in_sync: true`.

### Implementation

- [x] T307 Add `GET /api/comparison/validate` to compare every Source row with the Confluent target
- [x] T308 Add `GET /api/comparison/lag-history` to `backend/routers/comparison.py` — reads Confluent samples from `lag_store.py`; supports `?limit=500`

**Checkpoint**: `GET /api/comparison/validate` returns 600 rows, `all_in_sync: true` (after CDCs settle). `GET /api/comparison/lag-history` returns empty list before any load test.

---

## Phase 4: User Story 2 — Load Test Engine (Priority: P1)

**Goal**: `POST /api/load-test/start` replays `movements_seed.csv` events at a configurable rate against source DB.

**Independent Test**: `POST /api/load-test/start {rate: 10, total: 50}` runs 50 events; `GET /api/load-test/status` shows progress; `GET /api/load-test/results` shows lag stats after completion.

### Implementation

- [x] T309 Create `backend/routers/load_test.py` with `POST /api/load-test/start` — validates body (rate 1–200, total 1–10000); checks not already running (409 if so); loads `movements_seed.csv` via `movements_csv.py`; starts background `asyncio.create_task(run_load_test(...))` and returns immediately with `test_id`; `summary="Start load test replay"`
- [x] T310 Implement `run_load_test()` coroutine in `load_test.py` — iterates `movements_seed.csv` events up to `total`; for each: assigns fresh `operation_id = uuid4()`; picks a random store_id (one of the 3 fixed UUIDs); calls internal sell logic directly (import from `routers/operations.py`); catches `InsufficientStockError` → mark skipped; after each event, waits `1.0/rate` seconds (rate control); after each event: samples `GET /api/comparison` for the affected row and appends `LagDataPoint` to lag store; on completion calls `complete_test(results)` with p50/p95/max lag per pipeline
- [x] T311 [P] Implement `GET /api/load-test/status` in `load_test.py` — returns `LoadTestStatus` from `load_test_state.get_status()`; `summary="Get load test progress"`
- [x] T312 [P] Implement `GET /api/load-test/results` in `load_test.py` — returns `LoadTestResults` from `load_test_state.get_results()`; 404 if no completed test; `summary="Get load test lag statistics"`
- [x] T313 [P] Implement `POST /api/load-test/stop` in `load_test.py` — sets `_state["running"] = False` to signal the background coroutine to stop; returns `{stopped: true, events_sent_before_stop: N}`; `summary="Stop running load test"`
- [x] T314 Register `load_test.py` router in `main.py` under `/api` prefix

**Checkpoint**: Full load test lifecycle works: start → status → stop → results. `lag_store` has data points after test. Duplicate start returns 409.

---

## Phase 5: User Story 1 — Comparison Dashboard UI (Priority: P1)

**Goal**: Browser loads `/` and shows live comparison table refreshing every 2 seconds.

**Independent Test**: Open `http://localhost:8000` in browser. Sell a product. Within 4 seconds, the quantity column updates.

### Implementation

- [x] T315 Create `backend/static/index.html` with Source and Confluent target columns, lag chart, alerts feed, and load-test status
- [x] T316 Create `backend/static/styles.css` — minimal styles: table zebra striping; green `✅` / amber `⚠️` / red `❌` status colours; monospace font for qty/lag values; chart container sizing; responsive table with horizontal scroll on small screens
- [x] T317 Create `backend/static/app.js` to render comparison rows, Confluent lag history, and load-test progress
- [x] T318 Add Chart.js CDN to `index.html` — `<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.3/dist/chart.umd.min.js">` — no npm build pipeline required
- [x] T319 Mount `backend/static/` as StaticFiles in `main.py` — `app.mount("/", StaticFiles(directory="static", html=True), name="static")` — add after all API routers so `/api/*` routes take precedence
- [ ] T320 Verify dashboard — `docker compose up`; open `http://localhost:8000`; table shows 50 rows; lag chart renders; refresh happens every 2s

**Checkpoint**: Dashboard opens in browser. Table shows data. Lag chart renders. 2-second auto-refresh works.

---

## Phase 6: User Story 4 — Flink Analytics Panel (Priority: P2)

**Goal**: Dashboard shows Flink `available_quantity` column and live alerts feed.

- [x] T321 Add `GET /api/flink/availability` to `backend/routers/comparison.py` — reads latest messages from `inventory.availability` Kafka topic using `aiokafka`; returns `[{store_id, product_id, available_quantity, last_updated}]`; timeout 1s (gracefully returns empty if Flink not running); `summary="Flink computed availability"`
- [x] T322 Add `GET /api/flink/alerts` — reads latest messages from `inventory.alerts` Kafka topic; returns last 20 alerts; `summary="Flink low-stock alerts"`
- [x] T323 Update `app.js` — add `flink_available_qty` column to comparison table (hidden if Flink not running); add alerts feed panel: poll `GET /api/flink/alerts` every 3s; render each alert as a styled card with store, SKU, quantity, type (low_stock = ⚠️, stock_recovered = ✅)

**Checkpoint**: Flink columns visible in dashboard. Alert appears within 5s of a qualifying sell.

---

## Phase 7: User Story 5 — Demo Scenario (Priority: P3)

**Goal**: `POST /api/demo/run {scenario: "full_cycle"}` executes a scripted 5-step sequence.

- [x] T324 Create `backend/routers/demo.py` — defines `FULL_CYCLE_STEPS` list per plan.md; `POST /api/demo/run` accepts `{scenario: "full_cycle"}`; starts background task `run_demo_scenario()`; returns `{demo_id, started_at}`; `summary="Run scripted demo scenario"`
- [x] T325 Implement `run_demo_scenario()` to run each operation, wait for the Confluent target, and record observed lag
- [x] T326 [P] Implement `GET /api/demo/log` — returns current `_demo_log` as `DemoLogResponse`; returns empty list if no demo has run; `summary="Get demo scenario step log"`
- [x] T327 Register `demo.py` router in `main.py`

**Checkpoint**: `POST /api/demo/run` executes all 5 steps. `GET /api/demo/log` shows step-by-step results with lag values.

---

## Phase 8: Phase 4 Definition of Done Validation

- [ ] T328 End-to-end validation — `GET /api/comparison/validate` after 60s idle → `all_in_sync: true` for all 600 rows
- [ ] T329 Load test validation — run 500 events at 50/s and verify `confluent.max_lag_ms` is non-null
- [ ] T330 Dashboard validation — open browser; sell 5 units; observe table update within 4 seconds; observe lag chart gain a new data point
- [ ] T331 Demo scenario validation — `POST /api/demo/run`; `GET /api/demo/log` → all 5 steps complete with `in_sync: true`

**Checkpoint: Phase 4 Definition of Done complete.**

- [ ] `GET /api/comparison` — lag_ms non-null for both pipelines ✅
- [ ] `GET /api/comparison/validate` → `all_in_sync: true` after 60s idle ✅
- [ ] `GET /api/comparison/lag-history` returns time-series data ✅
- [ ] Dashboard (`/`) renders comparison table with auto-refresh ✅
- [ ] Load test runs 500 events at 50/s without crashing ✅
- [ ] `GET /api/load-test/results` shows lag stats ✅
- [ ] `POST /api/load-test/stop` halts test within 1s ✅
- [ ] Flink `available_quantity` visible in dashboard ✅
- [ ] Alerts feed shows low-stock events ✅
- [ ] `POST /api/demo/run {scenario: "full_cycle"}` completes all 5 steps ✅

---

## Dependencies & Execution Order

- **Setup (T301–T303)**: No dependencies — start immediately.
- **Foundational (T304–T306)**: Depends on Setup.
- **Validation endpoints (T307–T308)**: Depends on Foundational (T304 for lag_store).
- **Load test engine (T309–T314)**: Depends on T305 (state), T306 (CSV), T304 (lag_store). T311–T313 parallel with T310.
- **Dashboard UI (T315–T320)**: Depends on comparison endpoints (Phase 1 T020) existing; parallel with load test engine.
- **Flink panel (T321–T323)**: Depends on T315–T317 (dashboard base); depends on Phase 3 Flink being running.
- **Demo scenario (T324–T327)**: Depends on all operation routers (Phase 1) and lag measurement (T307).
- **Validation (T328–T331)**: Depends on all prior phases being complete.

### Parallel Opportunities

- T302, T303 (setup) — parallel.
- T304, T305, T306 (foundational modules) — all parallel.
- T307, T308 (comparison extensions) — parallel with each other.
- T309 depends on T305+T306; T311, T312, T313 parallel with T310.
- T315, T316, T317 (HTML, CSS, JS) — all parallel.
- T324, T326 (demo endpoints) — parallel.

---

## Notes

- `run_load_test()` calls internal operation logic directly (import from `routers/operations.py`) — NOT via HTTP round-trip — to avoid adding network overhead to lag measurement.
- Lag history is in-memory only — it resets on backend restart or new load test. This is intentional (prototype scope).
- Chart.js is loaded from CDN — no npm, no webpack, no build step. If CDN is unavailable, self-host the minified JS in `backend/static/`.
- `aiokafka` consumer for Flink alerts must handle the case where the Confluent pipeline (Phase 3) is not yet running — return empty list gracefully, do not error.
- The "Start Load Test" button in the dashboard must disable itself while a test is running and re-enable on completion or stop.

## Implementation status (updated)

- T301-T319 and T321-T327 are implemented and smoke-tested against the running backend: load test start / 409 / status / stop / results, demo run / log, validate, lag-history, Flink endpoints, and the static dashboard served at `/`.
- **Open: T320, T328-T331** need the Confluent target populated; T320 and T330 also need a manual browser check.
- Deviation: the Flink endpoints are registered under `/api/flink` via `comparison.flink_router` (tasks listed them in `comparison.py`; paths follow the dashboard plan). Flink data is served from an in-memory mirror of the two topics (`backend/flink_feed.py`) started in the app lifespan.
- Deviation: the load test samples lag every `rate // 5`-th event (max 5 concurrent probes) rather than every event, to avoid saturating DB pools at high rates. Lag is computed from DB-side timestamps, so accuracy is unaffected.
