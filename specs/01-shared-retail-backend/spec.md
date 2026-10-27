# Feature Specification: Phase 1 — Shared Retail Backend

**Feature Branch**: `01-shared-retail-backend`

**Created**: 2025-10-21

**Status**: Draft

**Input**: Retail Inventory Synchronization Lab — foundation layer that both CDC pipelines read from.

---

## User Scenarios & Testing

### User Story 1 — View the product catalog (Priority: P1)

A demo operator opens the system and wants to see what products are available and at what price, to understand the dataset before running any transactions.

**Why this priority**: Everything else (sell, restock, compare) depends on knowing which product IDs exist. This is the lowest-risk, highest-value first deliverable.

**Independent Test**: `GET /api/products` returns a non-empty JSON list with `product_id`, `sku`, `name`, `category`, `unit_price`. Can be verified with `curl` immediately after seed.

**Acceptance Scenarios**:

1. **Given** the seed has run, **When** `GET /api/products` is called, **Then** a list of 200 products is returned with all required fields present.
2. **Given** 200 seeded products, **When** `GET /api/products?category=KITCHENWARE` is called, **Then** only products in that category are returned.
3. **Given** 200 seeded products, **When** `GET /api/products?q=mug` is called, **Then** only products whose name contains "mug" (case-insensitive) are returned.
4. **Given** a valid request, **When** `GET /api/stores` is called, **Then** 3 stores are returned with `store_id`, `store_name`, `location`.

---

### User Story 2 — View current inventory balances (Priority: P1)

A demo operator needs to see how much stock each store has for each product before and after a transaction, to confirm the system is working correctly.

**Why this priority**: The comparison dashboard in Phase 4 depends on reading balances; this endpoint is also required to validate Phase 1 correctness.

**Independent Test**: `GET /api/inventory` returns a list of balance rows joining stores + products + balances. Filterable by store or product.

**Acceptance Scenarios**:

1. **Given** the seed has run, **When** `GET /api/inventory` is called, **Then** 600 rows are returned (3 stores × 200 products), each with `store_name`, `sku`, `quantity`, `version`, `updated_at`.
2. **Given** a valid `store_id`, **When** `GET /api/inventory?store_id=<uuid>` is called, **Then** only that store's 200 balance rows are returned.
3. **Given** a valid `product_id`, **When** `GET /api/inventory?product_id=<uuid>` is called, **Then** 3 rows (one per store) are returned for that product.

---

### User Story 3 — Sell products (reduce stock) (Priority: P1)

A store manager sells 5 units of a product. The system must atomically deduct stock, record the movement, and reject duplicate submissions.

**Why this priority**: This is the primary CDC event generator. Without sales, there is nothing for the CDC pipelines to replicate.

**Independent Test**: `POST /api/inventory/sell` with valid body reduces `quantity` in `inventory_balances` by the sold amount and inserts a row in `inventory_movements`.

**Acceptance Scenarios**:

1. **Given** store A has 100 units of product X, **When** `POST /api/inventory/sell {operation_id, store_id, product_id, quantity: 5}` is called, **Then** source DB balance shows 95, a movement row with `quantity_delta=-5` and `movement_type=sale` exists, response is HTTP 200.
2. **Given** a sale was already processed with `operation_id=X`, **When** the same request is resubmitted, **Then** HTTP 409 is returned and the balance remains unchanged.
3. **Given** store A has 3 units of product X, **When** a sale of 10 units is requested, **Then** HTTP 422 is returned with message "Insufficient stock" and no movement is recorded.
4. **Given** a valid sale, **When** the transaction commits, **Then** `inventory_balances.version` is incremented by 1 and `updated_at` is refreshed.

---

### User Story 4 — Restock products (increase stock) (Priority: P2)

A warehouse manager receives a shipment and adds 200 units of a product to a store's inventory.

**Independent Test**: `POST /api/inventory/restock` increases balance and appends movement with positive `quantity_delta`.

**Acceptance Scenarios**:

1. **Given** store B has 50 units of product Y, **When** `POST /api/inventory/restock {operation_id, store_id, product_id, quantity: 200}` is called, **Then** balance shows 250, movement row with `quantity_delta=+200` and `movement_type=restock` exists.
2. **Given** same `operation_id` is resubmitted, **Then** HTTP 409 and no change.

---

### User Story 5 — Transfer stock between stores (Priority: P2)

A regional manager moves 30 units from the London store to the Manchester store to balance supply.

**Why this priority**: Transfer is the most complex operation (two-store atomic). It is required by Phase 4 load scenarios but not by Phase 2/3 CDC verification.

**Independent Test**: `POST /api/inventory/transfer` atomically decrements source store and increments destination store in one transaction.

**Acceptance Scenarios**:

1. **Given** London has 100 units and Manchester has 50 units of product Z, **When** `POST /api/inventory/transfer {operation_id, from_store_id: London, to_store_id: Manchester, product_id: Z, quantity: 30}` is called, **Then** London shows 70, Manchester shows 80, two movement rows exist (`transfer_out` and `transfer_in`), both in one transaction.
2. **Given** London has 20 units, **When** a transfer of 30 is requested, **Then** HTTP 422 "Insufficient stock at source store" and neither balance changes.
3. **Given** same `operation_id` is resubmitted, **Then** HTTP 409 and no change to either store.
4. **Given** a transfer request, **When** locks are acquired, **Then** they are always acquired in ascending UUID order (lower `store_id` UUID first) to prevent deadlock — verifiable by code review.

---

### User Story 6 — Return products (Priority: P3)

A customer returns 2 units; the store re-adds them to inventory.

**Independent Test**: `POST /api/inventory/return` increases balance with `movement_type=return`.

**Acceptance Scenarios**:

1. **Given** store C has 40 units, **When** `POST /api/inventory/return {operation_id, store_id, product_id, quantity: 2}`, **Then** balance shows 42, movement row with `quantity_delta=+2`, `movement_type=return`.
2. **Given** same `operation_id`, **Then** HTTP 409.

---

### Edge Cases

- What happens when `quantity` in a sell/transfer/return request is 0 or negative? → HTTP 422, rejected before DB access.
- What happens when `store_id` or `product_id` does not exist? → HTTP 404 with a clear message.
- What happens when two concurrent sell requests for the same product race? → Row-level `FOR UPDATE` lock serializes them; only one can succeed if the second would underflow.
- What happens if the UCI dataset download fails? → Seed script documents a manual download fallback; system cannot seed without the processed CSV.
- What happens if Docker host clock drifts? → Documented known limitation for Phase 4 lag measurements.

---

## Requirements

### Functional Requirements

- **FR-001**: System MUST provide a `GET /api/products` endpoint returning all seeded products, filterable by `category` and text search `q`.
- **FR-002**: System MUST provide a `GET /api/stores` endpoint returning all 3 seeded stores.
- **FR-003**: System MUST provide a `GET /api/inventory` endpoint returning balance rows joinable with product and store, filterable by `store_id` and `product_id`.
- **FR-004**: System MUST provide `POST /api/inventory/sell` that atomically deducts stock within a single DB transaction following the 5-step pattern (idempotency check → lock → validate → append movement → update balance).
- **FR-005**: System MUST provide `POST /api/inventory/restock` that atomically adds stock with the same 5-step pattern.
- **FR-006**: System MUST provide `POST /api/inventory/transfer` that atomically moves stock across two stores in a single transaction, locking balance rows in ascending UUID order.
- **FR-007**: System MUST provide `POST /api/inventory/return` with the same idempotency + lock + append pattern.
- **FR-008**: All mutation endpoints MUST return HTTP 409 when an `operation_id` has already been processed for the same `(store_id, product_id)`.
- **FR-009**: All mutation endpoints MUST return HTTP 422 when the requested quantity would result in negative stock.
- **FR-010**: The UCI ingest script MUST produce deterministic output — re-running it on the same input produces bit-identical CSVs.
- **FR-011**: The seed script MUST be idempotent — re-running it on an already-seeded DB produces no duplicates and no errors.
- **FR-012**: System MUST expose a comparison endpoint that reads the same row from source and Confluent target and returns quantity, version, timestamps, and lag.

### Key Entities

- **Product**: Catalog item with `product_id` (UUID), `sku`, `name`, `category`, `unit_price`.
- **Store**: Physical location with `store_id` (UUID), `store_name`, `location`.
- **InventoryBalance**: Current stock level — `(store_id, product_id)` PK, `quantity`, `version`, `updated_at`.
- **InventoryMovement**: Immutable event log — `movement_id`, `operation_id`, `store_id`, `product_id`, `movement_type`, `quantity_delta`, `occurred_at`.

---

## Success Criteria

- **SC-001**: `docker compose up` starts all 4 containers healthy within 60 seconds on a developer laptop.
- **SC-002**: `python scripts/ingest_uci_dataset.py` produces `products.csv` with exactly 200 rows and `movements_seed.csv` with exactly 10,000 rows.
- **SC-003**: `python db/seeds/seed.py` loads 3 stores, 200 products, and 600 balance rows into the source DB within 30 seconds.
- **SC-004**: `GET /api/products` responds in under 200 ms for the full 200-product list.
- **SC-005**: `POST /api/inventory/sell` with a valid request responds in under 500 ms under single-user load.
- **SC-006**: A duplicate `operation_id` submission reliably returns HTTP 409 — verified by running the same POST twice.
- **SC-007**: A sell request that would result in negative stock reliably returns HTTP 422.
- **SC-008**: `GET /api/comparison` returns source and Confluent target rows; target may be null before CDC connects.

---

## Assumptions

- The UCI Online Retail II dataset is publicly accessible at the UCI ML Repository URL; if unavailable, a cached `.xlsx` in `data/raw/` is used.
- All three PostgreSQL instances run on the same Docker host during Phase 1 development.
- No authentication is required on the FastAPI API for this prototype (internal demo only).
- The seed script runs outside Docker (directly on the developer host) against the exposed port 5432.
- Mobile/browser UI is out of scope for Phase 1 — `curl` and the auto-generated OpenAPI UI (`/docs`) are sufficient.
