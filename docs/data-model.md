# RetailSync data model

This is the shared logical model. Exact SQL types, indexes, and migrations are owned by
SPEC-002. Identifiers are UUIDs unless a migration documents another choice. Monetary values are
integer VND (`NUMERIC(14,0)`); timestamps are UTC.

## Source database

| Entity | Essential fields and constraints |
|---|---|
| `categories` | `category_id`, unique `name` |
| `products` | `product_id`, unique `sku`, `category_id`, `name`, `unit_price`, `low_stock_threshold`, `active` |
| `stores` | `store_id`, unique `code`, `name`, `node_type` (`STORE` sells to customers, `DC` is a distribution center), `active` |
| `customers` | `customer_id`, unique nullable `email`/`phone`, `name`, `active` |
| `loyalty_tiers` | `tier_id`, unique `name`, non-overlapping `min_points`, optional `max_points` |
| `inventory_balances` | PK `(store_id, product_id)`, non-negative `quantity`, `version`, `updated_at` |
| `restocks` | `restock_id`, unique idempotency relation, store/product, positive quantity (stock received) |
| `stock_transfers` | `transfer_id`, `from_node_id` (DC) to `to_node_id` (store), product, positive quantity, `REQUESTED|SHIPPED|RECEIVED|CANCELLED`, `version`, unique idempotency key. A partial unique index allows one open (`REQUESTED` or `SHIPPED`) transfer per destination and product |
| `sales_orders` | `order_id`, customer/store, `PENDING|COMPLETED|CANCELLED`, total snapshot, idempotency key, timestamps |
| `sales_order_items` | `order_item_id`, order/product, positive quantity, unit-price snapshot, line total |
| `sales_returns` | `return_id`, original order, idempotency key, refund total, timestamps |
| `sales_return_items` | `return_item_id`, return/order item, positive quantity, refund amount, `restockable` |
| `idempotency_keys` | unique `(scope, key)`, request hash, status/result reference |

Orders/items and returns/items are immutable after their valid state transition except for
explicit status/timestamp fields. The aggregate returned quantity for an order item cannot exceed
its purchased quantity. Stock received from suppliers is recorded in `restocks`; sales and
returns change `inventory_balances` in the same transaction as their order or return rows.

Stock transfers move stock between nodes without touching sales. Shipping takes the quantity out
of the distribution center's balance, so the goods are in transit and in neither balance. Receiving
adds it to the store's balance. Both steps run in one transaction with the status change, so the
sum of all balances plus the quantity of `SHIPPED` transfers never changes. Transfers are not
revenue: they have no price and never create `sales_orders` rows.

## Replica and serving databases

Replica tables mirror selected source tables and are written only by the replication sink.
Serving tables are written only from derived Kafka output:

- `inventory_availability`: key `(store_id, product_id)`, quantity, status, source version, `as_of`.
- `low_stock_alerts`: deterministic transition ID, old/new status, quantity, event time.
- `customer_loyalty_accounts`: key `customer_id`, total points, tier, `as_of`.
- `loyalty_order_points`: key `order_id`, customer, net eligible VND, current contribution.
- `loyalty_point_history`: deterministic contribution-version ID and signed adjustment.

`replenishment.requests` is a Kafka topic, not a serving table. Its key is
`(to_store_id, product_id)` and its value holds `source_dc_id`, `store_quantity`,
`low_stock_threshold`, `dc_quantity`, `suggested_qty`, `source_version` and `as_of`. A key is
removed with a tombstone once the store is no longer at or below its threshold.

Neither replica nor serving tables are included in the source CDC publication.
