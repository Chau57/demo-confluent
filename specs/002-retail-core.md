# SPEC-002 - Retail Core Application

## 1. Objective & Scope

Deliver the PostgreSQL source model, the FastAPI transactional application, and a minimal
static HTML/CSS/JavaScript UI. The application must work when Kafka and Flink are
unavailable: the source database is the only authority for stock and transactions.

Out of scope: loyalty points or tiers logic (only the `loyalty_tiers` reference table
remains as customer reference data), authentication, and any derived calculation in FastAPI.

## 2. Functional Requirements

- Categories, products, stores, customers, `loyalty_tiers` reference rows, inventory balances,
  restocks, stock transfers, orders/items, and returns/items are persisted with constraints.
- Checkout locks balances in deterministic product order, rejects insufficient stock,
  updates balances, and completes the order in one transaction.
- Restock, transfer, and partial-return operations are atomic and idempotent. Returns cannot
  exceed the eligible purchased quantity and only restock inventory when marked restockable.
- The UI is two static pages on port 8000: the customer storefront (`/customer`) and the
  pipeline demo (`/admin`), which has **Operate** (sell, restock, return) and
  **Replenishment orchestration** sections.
- Repeatable seed (`db/seeds/seed.py`) creates 3 stores plus one distribution centre
  (`DC-HCM`), 200 products, 100 customers, and 800 inventory balances.

## 3. Technical Design

Async FastAPI/SQLAlchemy modular monolith (`backend/`). Kafka is not in the HTTP write path.
Schema is managed by Alembic (`db/alembic`); the head revision is `20261105_04`. The UI is plain
static files with no build step.

Static assets live in `backend/static` (tracked: `admin.html/js/css`, `customer.html/js/css`,
`favicon.svg`):

| URL | Served from | Purpose |
|---|---|---|
| `/admin` (aliases `/dashboard`, `/transforms`) | `backend/static/admin.html` | Pipeline demo dashboard: source vs target comparison, orders, restock, return, transfers |
| `/customer` (`/` redirects here) | `backend/static/customer.html` | Customer storefront |
| `/health` | app | Liveness |
| `/docs` | FastAPI | OpenAPI UI |

The Docker image (`backend/Dockerfile`, build context = repo root) copies `backend/` including
`backend/static`; there is no separate UI build.

Start command (verified), from the repo root so the root `.env` is picked up:

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

`backend/main.py` is a compatibility shim asserted by `tests/test_backend_structure.py` and must
be kept. All routers are mounted under the `/api` prefix. `backend/config.py` reads `.env` from
the current working directory.

Two database sessions exist: `get_source_db` (authoritative, `SOURCE_DB_URL`) and the serving
session (`DATABASE_URL_UNPOOLED`, read-only use of sink-replicated and Flink-derived data).
Config is described in SPEC-001 section 3.

## 4. Data Contracts

Canonical entities are in `docs/data-model.md`; HTTP contracts are in
`docs/api-contracts.md`. Money is integer VND (`NUMERIC(14,0)`), quantities are positive on
commands, inventory is non-negative, and each mutation uses a stable `Idempotency-Key`.

### API routes (all prefixed `/api`)

| Method | Path | Purpose |
|--------|------|---------|
| GET | `/products`, `/stores`, `/customers` | Reference reads from source |
| GET | `/inventory` | Source balances (filters `store_id`, `product_id`, `limit`) |
| POST | `/orders` | Create order (price snapshot) |
| POST | `/orders/{id}/complete` | Complete order, decrement stock |
| GET | `/orders/{id}` | Order with items and eligible return quantity |
| POST | `/orders/{id}/returns` | Partial return |
| POST | `/inventory/checkout` | One-call storefront quick checkout |
| POST | `/inventory/restocks` | Receive supplier stock at a distribution center (stores return `RESTOCK_DC_ONLY`) |
| POST | `/replenishment/requests` | Decide a transfer from current stock for a store and product |
| POST/GET | `/transfers`, `/transfers/{id}` | Create, list, get transfer |
| POST | `/transfers/{id}/ship`, `/receive`, `/cancel` | Transfer transitions |
| GET | `/inventory/availability` | Derived read (Flink output replicated to target) |
| GET | `/inventory/alerts` | Derived read (low-stock alerts) |
| GET | `/demo/comparison` | Source vs replica vs serving inventory comparison, one status per layer (`SYNCED`, `LAGGING`, `MISMATCH`, `MISSING`, `AHEAD`, `UNAVAILABLE`) |
| GET | `/metrics`, `/metrics/json` | In-process counters, also under `/api` (see `docs/api-contracts.md`) |

`/inventory/availability` and `/inventory/alerts` only read derived data; FastAPI never
computes it. The `replenishment.requests` topic has no sink; the consumer
`scripts/replenishment_consumer.py` reads it and calls `POST /replenishment/requests`, which
decides from current stock and ignores any quantity suggested upstream.

Every response carries an `X-Correlation-ID` header (the request's `X-Correlation-ID` or
`X-Request-ID` when present, otherwise a generated UUID).

## 5. Implementation Tasks

- [x] Add Alembic and the complete source schema.
- [x] Remove the Kafka command wait so inventory mutations commit directly.
- [x] Split inventory transaction services from their FastAPI HTTP adapters.
- [x] Implement order, restock, transfer, and return APIs plus source read APIs.
- [x] Add serving read interfaces without computing derived values in FastAPI.
- [x] Build the three business-facing UI tabs and repeatable seed data.
- [x] Remove the loyalty-points feature (Alembic revision drops loyalty tables except
      `loyalty_tiers`).

## 6. Acceptance Criteria & Tests

Unit and database integration tests cover state transitions, price snapshots, insufficient
stock rollback, deterministic locks, duplicate requests, concurrent checkout, restock, and
partial-return limits. Business writes pass with Kafka/Flink stopped.

Run: `.\.venv\Scripts\python.exe -m pytest tests -q`. Database-backed tests are skipped
unless their opt-in environment variable is set (see SPEC-005).

## 7. Dependencies & Constraints

Depends on SPEC-001. No Flink-derived value may validate checkout. Order creation and
completion are separate API transitions; the UI convenience button calls both in sequence.

## 8. Status & Open Decisions

**Status:** Implemented. No open decisions.
