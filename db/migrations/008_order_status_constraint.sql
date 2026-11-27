-- Older installations also have the order enum duplicated as a CHECK constraint.
-- This runs after 007 commits the new PostgreSQL enum values.
ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS sales_orders_check;
ALTER TABLE sales_orders DROP CONSTRAINT IF EXISTS ck_sales_orders_status;
ALTER TABLE sales_orders ADD CONSTRAINT ck_sales_orders_status CHECK (
    status IN ('PENDING', 'SHIPPING', 'DELIVERED', 'COMPLETED', 'RETURNED', 'CANCELLED')
);
