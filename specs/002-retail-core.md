# SPEC-002 - Retail Core Application

## 1. Objective & Scope

Deliver the PostgreSQL source model, FastAPI transactional application, and minimal React +
TypeScript + Tailwind UI. It must work when Kafka and Flink are unavailable.

## 2. Functional Requirements

- Categories, products, stores, customers, loyalty tier references, inventory balances and
  movements, orders/items, and returns/items are persisted with required constraints.
- Checkout locks balances in deterministic product order, rejects insufficient stock, records
  SALE movements, updates balances, and completes the order in one transaction.
- Restock and partial return operations are atomic and idempotent. Returns cannot exceed the
  eligible purchased quantity and only restock inventory when marked restockable.
- The UI exposes Products, Sales/Checkout, Inventory/Restock/Return, and Customer Loyalty.
- Repeatable seeds create about 3 stores, 200 products, 100 customers, and initial inventory.

## 3. Technical Design

Refactor the existing async FastAPI/SQLAlchemy modular monolith. Remove Kafka from the HTTP
write path; reuse the current row-lock pattern. Introduce Alembic before expanding the schema.
Replace vanilla technical dashboards with a Vite React UI. Source PostgreSQL is authoritative
for stock and transactions; derived loyalty reads may be stale or unavailable.

## 4. Data Contracts

Canonical entities and constraints are in `docs/data-model.md`; HTTP contracts are in
`docs/api-contracts.md`. Money is integer VND (`NUMERIC(14,0)`), quantities are positive on
commands, inventory is non-negative, and each mutation uses a stable idempotency key.

## 5. Implementation Tasks

- [x] Add Alembic and the complete source schema.
- [x] Remove the Kafka command wait so existing inventory mutations commit directly.
- [x] Split existing inventory transaction services from their FastAPI HTTP adapters.
- [x] Implement order, restock, and return APIs plus source read APIs.
- [x] Add serving read interfaces without computing derived values in FastAPI.
- [x] Build the four business-facing UI areas and repeatable seed data.
- [x] Retire comparison, transforms, load-test, scripted-demo, and technical dashboard routes.
- [x] Retire transfer after equivalent core behavior is covered by tests.

## 6. Acceptance Criteria & Tests

Unit and database integration tests cover state transitions, price snapshots, insufficient
stock rollback, deterministic locks, duplicate requests, concurrent checkout, restock, and
partial-return limits. Business writes pass with Kafka/Flink stopped. UI tests call real APIs.

## 7. Dependencies & Constraints

Depends on SPEC-001. No Flink-derived value may validate checkout. Do not remove legacy paths
until equivalent core behavior is covered by tests.

## 8. Status & Open Decisions

**Status:** Implemented. Order creation and completion remain separate API transitions; the UI
provides a one-action checkout convenience that calls both in sequence. Per-order loyalty point
rounding remains proposed as `FLOOR(net_eligible_vnd / 10000)` for confirmation in SPEC-004.
