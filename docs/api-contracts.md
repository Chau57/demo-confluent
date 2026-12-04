# RetailSync API contracts

All endpoints are under `/api`. Operational reads are sourced from PostgreSQL source and labelled
as committed. Derived reads are labelled as eventual and include an `as_of` timestamp. Mutations
accept an `Idempotency-Key` header.

## Planned endpoints

| Method and path | Purpose |
|---|---|
| `GET /products` | Browse active catalog products |
| `GET /stores` | Browse active selling stores. `?node_type=DC` lists distribution centers, `?node_type=ALL` both |
| `GET /customers` | Find customers for checkout |
| `POST /customers/login` | Passwordless demo sign-in by exact email or phone |
| `GET /orders?customer_id={id}` | List the signed-in customer's order history |
| `GET /inventory?store_id=...` | Read authoritative balances |
| `POST /orders` | Create a pending order with price snapshots |
| `POST /orders/{order_id}/complete` | Atomically validate stock and complete the sale |
| `POST /orders/{order_id}/receive` | Customer confirms delivery (`SHIPPING` to `DELIVERED`) and starts the 3-day return window |
| `GET /orders/{order_id}` | Read order, items, and eligible return quantities |
| `POST /inventory/restocks` | Atomically receive supplier stock at a distribution center. Stores are supplied by DC-to-store transfers; a store `store_id` returns `RESTOCK_DC_ONLY` (422) |
| `POST /replenishment/requests` | Body `{store_id, product_id}` only. Recomputes the need from current stock and returns `CREATED`, `EXISTING` (open transfer) or `NOT_NEEDED` with a reason |
| `POST /transfers` | Request stock from a distribution center for a store (`REQUESTED`, no stock moves) |
| `GET /transfers`, `GET /transfers/{id}` | List (filter `status`, `to_node_id`) or read transfers |
| `POST /transfers/{id}/ship` | `REQUESTED` to `SHIPPED`: take the stock out of the distribution center |
| `POST /transfers/{id}/receive` | `SHIPPED` to `RECEIVED`: add the stock to the store |
| `POST /transfers/{id}/cancel` | `REQUESTED` to `CANCELLED` (not allowed once shipped) |
| `POST /orders/{order_id}/returns` | Return within 3 days after delivery; a full return sets `RETURNED`, otherwise the order becomes `COMPLETED` after the window |
| `GET /inventory/availability` | Read Flink-derived availability/status |
| `GET /demo/comparison?store_id=...` | Read-only comparison of source, replica and Flink serving rows for one store (see below) |

## Inventory comparison

Each row carries the source quantity and version, the replica and serving rows, the legacy
booleans `replica_ok` and `serving_ok`, and a status per layer in `replica_status` and
`serving_status`:

| Status | Meaning |
|---|---|
| `SYNCED` | Same version and quantity as the source |
| `LAGGING` | Downstream version is older than the source |
| `MISMATCH` | Same version, different quantity (wrong data, not late) |
| `MISSING` | The source row has no downstream row |
| `AHEAD` | Downstream version is newer than the source snapshot. The source rows are re-read once; a row still `AHEAD` is not counted as synced |
| `UNAVAILABLE` | The layer cannot be read (for example `SERVING_DB_URL` is not set) |

`summary` holds `rows`, `source_units`, `replica_synced`, `serving_synced` and `fully_synced`.
`replica_extra` and `serving_extra` list product ids that exist downstream but not in the source
(`EXTRA`); they are `null` when the layer is unreadable.

## Observability endpoints

| Method and path | Purpose |
|---|---|
| `GET /metrics` | Prometheus text format (`version=0.0.4`). Served at the root and under `/api/metrics` |
| `GET /metrics/json` | The same in-process counters as JSON (also under `/api/metrics/json`) |

Counters are per process and reset on restart: `retailsync_uptime_seconds`,
`retailsync_transactions_total{operation}`, `retailsync_transactions_failed_total{operation,error}`,
`retailsync_replenishment_signals_total{outcome}` and `retailsync_http_requests_total{endpoint}`.

Every response carries an `X-Correlation-ID` header. The server reuses the request's
`X-Correlation-ID` (or `X-Request-ID`) when present and otherwise generates a UUID.

## Errors and idempotency

Errors use an object containing a stable code, human-readable message, and optional details.
Stable codes include `VALIDATION_ERROR`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`,
`ORDER_NOT_COMPLETABLE`, `INSUFFICIENT_STOCK`, `RETURN_EXCEEDS_PURCHASED`,
`TRANSFER_ALREADY_OPEN` (409), `TRANSFER_INVALID_STATE` (409) and `RESTOCK_DC_ONLY` (422).

Replaying an identical idempotent request returns its original result. Reusing the key with a
different payload returns `IDEMPOTENCY_CONFLICT`.
