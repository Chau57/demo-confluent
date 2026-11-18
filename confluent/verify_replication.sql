-- Compare this output between retail_source and retail_confluent_target.
-- Target-only replicated_at is excluded from the inventory_balances checksum.
SELECT 'categories' AS table_name, count(*) AS row_count,
       coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY category_id)), '') AS checksum
FROM categories t
UNION ALL
SELECT 'products', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY product_id)), '')
FROM products t
UNION ALL
SELECT 'stores', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY store_id)), '')
FROM stores t
UNION ALL
SELECT 'customers', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY customer_id)), '')
FROM customers t
UNION ALL
SELECT 'inventory_balances', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY store_id, product_id)), '')
FROM inventory_balances t
UNION ALL
SELECT 'restocks', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY restock_id)), '')
FROM restocks t
UNION ALL
SELECT 'stock_transfers', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY transfer_id)), '')
FROM stock_transfers t
UNION ALL
SELECT 'sales_orders', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY order_id)), '')
FROM sales_orders t
UNION ALL
SELECT 'sales_order_items', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY order_item_id)), '')
FROM sales_order_items t
UNION ALL
SELECT 'sales_returns', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY return_id)), '')
FROM sales_returns t
UNION ALL
SELECT 'sales_return_items', count(*), coalesce(md5(string_agg((to_jsonb(t) - 'replicated_at')::text, '|' ORDER BY return_item_id)), '')
FROM sales_return_items t
ORDER BY table_name;
