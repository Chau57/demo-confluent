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
| `POST /inventory/restocks` | Atomically restock one product |
| `POST /transfers` | Request stock from a distribution center for a store (`REQUESTED`, no stock moves) |
| `GET /transfers`, `GET /transfers/{id}` | List (filter `status`, `to_node_id`) or read transfers |
| `POST /transfers/{id}/ship` | `REQUESTED` to `SHIPPED`: take the stock out of the distribution center |
| `POST /transfers/{id}/receive` | `SHIPPED` to `RECEIVED`: add the stock to the store |
| `POST /transfers/{id}/cancel` | `REQUESTED` to `CANCELLED` (not allowed once shipped) |
| `POST /orders/{order_id}/returns` | Return within 3 days after delivery; a full return sets `RETURNED`, otherwise the order becomes `COMPLETED` after the window |
| `GET /inventory/availability` | Read Flink-derived availability/status |

## Errors and idempotency

Errors use an object containing a stable code, human-readable message, and optional details.
Stable codes include `VALIDATION_ERROR`, `NOT_FOUND`, `IDEMPOTENCY_CONFLICT`,
`ORDER_NOT_COMPLETABLE`, `INSUFFICIENT_STOCK`, `RETURN_EXCEEDS_PURCHASED`,
`TRANSFER_ALREADY_OPEN` (409) and `TRANSFER_INVALID_STATE` (409).

Replaying an identical idempotent request returns its original result. Reusing the key with a
different payload returns `IDEMPOTENCY_CONFLICT`.
