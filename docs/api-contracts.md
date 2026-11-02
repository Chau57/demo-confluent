# RetailSync API contracts

All endpoints are under `/api`. Operational reads are sourced from PostgreSQL source and labelled
as committed. Derived reads are labelled as eventual and include an `as_of` timestamp. Mutations
accept an `Idempotency-Key` header.

## Planned endpoints

| Method and path | Purpose |
|---|---|
| `GET /products` | Browse active catalog products |
| `GET /stores` | Browse active stores |
| `GET /customers` | Find customers for checkout |
| `GET /inventory?store_id=...` | Read authoritative balances |
| `POST /orders` | Create a pending order with price snapshots |
| `POST /orders/{order_id}/complete` | Atomically validate stock and complete the sale |
| `GET /orders/{order_id}` | Read order, items, and eligible return quantities |
| `POST /inventory/restocks` | Atomically restock one product |
| `POST /orders/{order_id}/returns` | Create a validated partial/full return |
| `GET /inventory/availability` | Read Flink-derived availability/status |
| `GET /customers/{customer_id}/loyalty` | Read Flink-derived points and tier |

## Errors and idempotency

Errors use an object containing a stable code, human-readable message, and optional details.
Stable codes include `VALIDATION_ERROR`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`,
`ORDER_NOT_COMPLETABLE`, `INSUFFICIENT_STOCK`, and `RETURN_EXCEEDS_PURCHASED`.

Replaying an identical idempotent request returns its original result. Reusing the key with a
different payload returns `IDEMPOTENCY_CONFLICT`.
