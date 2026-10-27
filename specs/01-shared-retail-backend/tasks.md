---
description: "Task list for Phase 1 — Shared Retail Backend"
---

# Tasks: Phase 1 — Shared Retail Backend

**Input**: `specs/01-shared-retail-backend/spec.md` + `specs/01-shared-retail-backend/plan.md`

**Prerequisites**: `docker-compose.yml` (EXISTS), `db/migrations/001_schema.sql` (EXISTS)

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Project scaffolding, dependency files, .gitignore

- [x] T001 Create `.gitignore` at project root — exclude `data/raw/`, `.env`, `__pycache__/`, `*.pyc`, `.venv/`, `data/processed/`
- [x] T002 [P] Create `scripts/requirements.txt` — pin `pandas==2.2.2`, `openpyxl==3.1.4`, `requests==2.32.3`, `tqdm==4.66.4`, `psycopg2-binary==2.9.9`
- [x] T003 [P] Create `db/seeds/requirements.txt` — pin `psycopg2-binary==2.9.9`, `pandas==2.2.2`
- [x] T004 [P] Create `backend/requirements.txt` — pin `fastapi==0.111.1`, `uvicorn[standard]==0.30.1`, `asyncpg==0.29.0`, `SQLAlchemy[asyncio]==2.0.31`, `pydantic-settings==2.3.4`

**Checkpoint**: All requirements files exist with pinned versions — no `>=` ranges.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core infrastructure that MUST be complete before any user story can be implemented.

**⚠️ CRITICAL**: No user story work can begin until this phase is complete.

- [x] T005 Create `backend/config.py` — `Settings` class using `pydantic-settings`; reads `SOURCE_DB_URL` and `CONFLUENT_TARGET_DB_URL`; validates both on startup
- [x] T006 [P] Create `backend/database.py` — source and Confluent `create_async_engine()` instances, session factories, and FastAPI dependencies using `AsyncSession`
- [x] T007 [P] Create `backend/models.py` — SQLAlchemy 2.0 ORM models: `Product`, `Store`, `InventoryBalance`, `InventoryMovement`; `MovementTypeEnum` Python Enum matching `movement_type_enum` PG type; all column names and types match `001_schema.sql` exactly
- [x] T008 [P] Create `backend/schemas.py` — Pydantic v2 models: `ProductResponse`, `StoreResponse`, `InventoryBalanceResponse`, `SellRequest` (operation_id, store_id, product_id, quantity > 0), `RestockRequest`, `TransferRequest` (operation_id, from_store_id, to_store_id, product_id, quantity > 0), `ReturnRequest`, `MutationResponse`, `TransferResponse`, `TargetState`, `ComparisonRow`, `ComparisonResponse`
- [x] T009 [P] Create `backend/Dockerfile` — `FROM registry.redhat.io/ubi9/python-311-minimal:latest`; `RUN useradd -m -u 1001 appuser`; `WORKDIR /app`; `COPY requirements.txt .`; `RUN pip install --no-cache-dir -r requirements.txt`; `COPY --chown=appuser:appuser . .`; `USER 1001`; `EXPOSE 8000`; `CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]`

**Checkpoint**: Foundation ready — `backend/` has config, database, models, schemas, Dockerfile. Run `python -c "from backend.config import Settings; from backend.models import Product"` to verify imports.

---

## Phase 3: User Story 1 — View product catalog & stores (Priority: P1) 🎯 MVP

**Goal**: `GET /api/products` and `GET /api/stores` return seeded data.

**Independent Test**: After seed, `curl http://localhost:8000/api/products` returns 200 with 200 items.

### Implementation for User Story 1

- [x] T010 Create `backend/routers/products.py` — `GET /api/products` reads from source DB; supports `?category=<str>`, `?q=<str>` (ilike on name), `?limit=<int default=500>`; returns list of `ProductResponse`; `summary="List products"` in decorator
- [x] T011 [P] Create `backend/routers/stores.py` — `GET /api/stores` reads all stores from source DB; returns list of `StoreResponse`; `summary="List stores"`

**Checkpoint**: User Story 1 fully functional. `GET /api/products?category=KITCHENWARE` returns filtered list.

---

## Phase 4: User Story 2 — View inventory balances (Priority: P1)

**Goal**: `GET /api/inventory` returns all 600 balance rows with store + product details.

**Independent Test**: `curl "http://localhost:8000/api/inventory?store_id=<uuid>"` returns 200 balance rows for that store.

### Implementation for User Story 2

- [x] T012 Create `backend/routers/inventory.py` — `GET /api/inventory` joins `inventory_balances` + `products` + `stores` from source DB; supports `?store_id=<uuid>`, `?product_id=<uuid>`, `?limit=<int default=600>`; returns list with `store_name`, `sku`, `quantity`, `version`, `updated_at`; `summary="View inventory balances"`

**Checkpoint**: `GET /api/inventory` returns 600 rows after seed; filter by store returns 200 rows; filter by product returns 3 rows.

---

## Phase 5: User Story 3 — Sell products (Priority: P1) 🎯 Core CDC event

**Goal**: `POST /api/inventory/sell` atomically deducts stock and appends a movement row.

**Independent Test**: Sell 5 units → GET inventory → quantity reduced by 5. Resend same request → 409.

### Implementation for User Story 3

- [x] T013 Create `backend/routers/operations.py` with module-level exception classes: `DuplicateOperationError` (→ 409), `InsufficientStockError` (→ 422), `NotFoundError` (→ 404)
- [x] T014 Implement `POST /api/inventory/sell` in `operations.py` — follow the exact 5-step transaction pattern from plan.md: (1) idempotency check with `SELECT ... FOR UPDATE SKIP LOCKED`, (2) balance lock with `SELECT ... FOR UPDATE`, (3) validate `quantity + delta >= 0`, (4) INSERT `inventory_movements` (movement_type=sale, quantity_delta=−quantity), (5) UPDATE `inventory_balances` quantity/version/updated_at; return `MutationResponse`; `summary="Sell products"`
- [x] T015 Implement `POST /api/inventory/restock` in `operations.py` — same 5-step pattern; movement_type=restock, quantity_delta=+quantity; no stock floor check; return `MutationResponse`; `summary="Restock products"`
- [x] T016 Implement `POST /api/inventory/return` in `operations.py` — same 5-step pattern; movement_type=return, quantity_delta=+quantity; return `MutationResponse`; `summary="Return products"`

**Checkpoint**: All three single-store operations pass. Duplicate operation_id returns 409. Over-sell returns 422. `inventory_balances.version` increments on each operation.

---

## Phase 6: User Story 5 — Transfer stock between stores (Priority: P2)

**Goal**: `POST /api/inventory/transfer` atomically moves stock across two stores in one transaction.

**Independent Test**: Transfer 30 from London to Manchester → both balances correct → single transaction (verify version increments on both rows).

### Implementation for User Story 6

- [x] T017 Implement `POST /api/inventory/transfer` in `operations.py` — acquire locks on BOTH balance rows inside ONE transaction in ASCENDING UUID order (add comment: `# INVARIANT: always lock lower UUID store_id first to prevent deadlock`); insert `transfer_out` movement (quantity_delta=−quantity) for source store; insert `transfer_in` movement (quantity_delta=+quantity) for destination store; update both balance rows; idempotency check uses the SAME `operation_id` — check for either movement_type to detect replay; return `TransferResponse`; `summary="Transfer stock between stores"`

**Checkpoint**: Transfer works. Under-stock at source returns 422. Same `operation_id` returns 409. Both stores' `version` incremented. Correct lock order verified by code review.

---

## Phase 7: User Story 4 / US6 — Restock & Return (Priority: P2)

*(Restock and Return were already implemented in T015/T016. This phase is for the seed and ingest scripts that are prerequisites for demo.)*

**Goal**: Seed database with UCI products, 3 stores, and 600 opening-balance rows.

- [x] T018 Create `scripts/ingest_uci_dataset.py` — (1) download UCI Online Retail II zip if `data/raw/online_retail_II.xlsx` not present; (2) load both sheets with pandas/openpyxl; (3) clean: drop cancellations, nulls, bad prices/qtys, test descriptions; (4) group by SKU → mode description, median price, sum qty; (5) select top-200 by qty; (6) assign deterministic UUID (`uuid.UUID(hashlib.md5(f"product:{sku}".encode()).hexdigest())`); (7) assign category via keyword map; (8) write `data/processed/products.csv`; (9) select 10,000 most-recent sales, fresh `operation_id` per row, write `data/processed/movements_seed.csv`
- [x] T019 [P] Create `db/seeds/seed.py` — connect to `SOURCE_DB_URL` (env var); (1) INSERT 3 stores with fixed UUIDs (`ON CONFLICT DO NOTHING`); (2) bulk-INSERT 200 products from `data/processed/products.csv` (`ON CONFLICT DO NOTHING`); (3) for each (store × product) INSERT `inventory_balances` with `random.seed(42)`, `qty = random.randint(50, 500)` (`ON CONFLICT DO NOTHING`); print summary counts

**Checkpoint**: `python scripts/ingest_uci_dataset.py` produces both CSVs. `python db/seeds/seed.py` prints "3 stores, 200 products, 600 balances inserted". Re-running seed produces no error.

---

## Phase 8: User Story 2+4 — Comparison endpoint (Priority: P1 for Phase 1 readiness)

**Goal**: `GET /api/comparison` queries source and Confluent target concurrently and returns lag data.

- [x] T020 Create `backend/routers/comparison.py` — `GET /api/comparison` accepts filters and limit; queries source and Confluent DBs in parallel; aligns rows by `(store_id, product_id)` and computes replication lag

**Checkpoint**: `GET /api/comparison` returns 600 rows. The Confluent section is null before CDC is wired (not an error). Response time < 500 ms.

---

## Phase 9: FastAPI App Assembly & Docker

**Purpose**: Wire all routers into main.py and confirm the Docker container builds and runs.

- [x] T021 Create `backend/main.py` with lifespan cleanup for both engines, CORS, API routers, and static assets
- [x] T022 Verify Docker build — `docker build -t retail-backend ./backend` succeeds with no errors
- [x] T023 Verify full stack — `docker compose up -d`; `curl http://localhost:8000/api/stores` returns 3 stores; `curl http://localhost:8000/docs` loads OpenAPI UI

**Checkpoint: Definition of Done — Phase 1 complete.**

- [x] `docker compose up` — all 4 containers healthy ✅
- [x] `python scripts/ingest_uci_dataset.py` — products.csv (200 rows) + movements_seed.csv (10,000 rows) ✅
- [x] `python db/seeds/seed.py` — 3 stores, 200 products, 600 balances ✅
- [x] `GET /api/products` → 200 products ✅
- [x] `GET /api/inventory` → 600 rows ✅
- [x] `POST /api/inventory/sell` → stock decrements, movement appended ✅
- [x] Same `POST` with same `operation_id` → 409 ✅
- [x] `POST /api/inventory/sell` with qty > stock → 422 ✅
- [x] `POST /api/inventory/transfer` → both stores updated atomically ✅
- [x] `GET /api/comparison` → returns rows (targets null) ✅
- [x] No hardcoded credentials ✅
- [x] `data/raw/` is gitignored ✅

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies — start immediately.
- **Foundational (Phase 2)**: Depends on Setup — BLOCKS all user stories.
- **User Stories (Phase 3–8)**: All depend on Foundational completion.
  - T010–T012 (read endpoints) can proceed in parallel after Foundational.
  - T013–T016 (write operations) can proceed in parallel after Foundational.
  - T017 (transfer) depends on T013 (exception classes).
  - T018–T019 (data scripts) can proceed in parallel from day 1 — they are Python scripts, not FastAPI code.
  - T020 (comparison) depends on T006 (database.py — three engines).
- **Assembly (Phase 9)**: Depends on all routers being complete.

### Parallel Opportunities

- T002, T003, T004 (requirements files) — all parallel.
- T005, T006, T007, T008, T009 (foundational files) — all parallel (different files).
- T010, T011, T012 (read routers) — all parallel.
- T013–T016 (operations) — T013 first, then T014/T015/T016 in parallel.
- T018, T019 (data scripts) — parallel with everything else.

---

## Notes

- Tasks marked [P] can be executed in parallel with other [P] tasks in the same phase.
- The transfer lock ordering invariant (ascending UUID) MUST appear as a code comment — it is verifiable only by code review.
- `movements_seed.csv` is generated but NOT loaded into the DB during Phase 1 — it is reserved for Phase 4 load testing.
- `backend/static/` directory is created as an empty placeholder in T021 — the actual dashboard is built in Phase 4.
