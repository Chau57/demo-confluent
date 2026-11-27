-- Customer-facing order lifecycle states.
ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'SHIPPING';
ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'DELIVERED';
ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'RECEIVED';
ALTER TYPE order_status_enum ADD VALUE IF NOT EXISTS 'RETURNED';
