CREATE EXTENSION IF NOT EXISTS "pgcrypto";

DO $$ BEGIN
    CREATE TYPE movement_type_enum AS ENUM ('SALE', 'RESTOCK', 'RETURN');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;
DO $$ BEGIN
    CREATE TYPE order_status_enum AS ENUM ('PENDING', 'COMPLETED', 'CANCELLED');
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS categories (
    category_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS products (
    product_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku VARCHAR(50) NOT NULL UNIQUE,
    category_id UUID NOT NULL REFERENCES categories(category_id),
    name TEXT NOT NULL,
    unit_price NUMERIC(14,0) NOT NULL CHECK (unit_price >= 0),
    low_stock_threshold INTEGER NOT NULL DEFAULT 10 CHECK (low_stock_threshold >= 0),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS stores (
    store_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    code VARCHAR(30) NOT NULL UNIQUE,
    name VARCHAR(100) NOT NULL,
    location VARCHAR(200),
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email VARCHAR(320) UNIQUE,
    phone VARCHAR(30) UNIQUE,
    name VARCHAR(200) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (email IS NOT NULL OR phone IS NOT NULL)
);

CREATE TABLE IF NOT EXISTS loyalty_tiers (
    tier_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(50) NOT NULL UNIQUE,
    min_points BIGINT NOT NULL UNIQUE CHECK (min_points >= 0),
    max_points BIGINT,
    CHECK (max_points IS NULL OR max_points >= min_points)
);

DO $$ BEGIN
  ALTER TABLE loyalty_tiers ADD CONSTRAINT loyalty_tier_ranges_excl
    EXCLUDE USING gist (
      int8range(min_points, COALESCE(max_points + 1, 9223372036854775807), '[)') WITH &&
    );
EXCEPTION WHEN duplicate_object THEN NULL; END $$;

CREATE TABLE IF NOT EXISTS inventory_balances (
    store_id UUID NOT NULL REFERENCES stores(store_id),
    product_id UUID NOT NULL REFERENCES products(product_id),
    quantity INTEGER NOT NULL DEFAULT 0 CHECK (quantity >= 0),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

CREATE TABLE IF NOT EXISTS sales_orders (
    order_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_id UUID REFERENCES customers(customer_id),
    store_id UUID NOT NULL REFERENCES stores(store_id),
    status order_status_enum NOT NULL DEFAULT 'PENDING',
    total_vnd NUMERIC(14,0) NOT NULL DEFAULT 0 CHECK (total_vnd >= 0),
    idempotency_key VARCHAR(200) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    cancelled_at TIMESTAMPTZ,
    CHECK (
      (status = 'PENDING' AND completed_at IS NULL AND cancelled_at IS NULL) OR
      (status = 'COMPLETED' AND completed_at IS NOT NULL AND cancelled_at IS NULL) OR
      (status = 'CANCELLED' AND completed_at IS NULL AND cancelled_at IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS sales_order_items (
    order_item_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES sales_orders(order_id) ON DELETE RESTRICT,
    product_id UUID NOT NULL REFERENCES products(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_vnd NUMERIC(14,0) NOT NULL CHECK (unit_price_vnd >= 0),
    line_total_vnd NUMERIC(14,0) NOT NULL CHECK (line_total_vnd >= 0),
    UNIQUE (order_id, product_id),
    CHECK (line_total_vnd = unit_price_vnd * quantity)
);

CREATE TABLE IF NOT EXISTS sales_returns (
    return_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id UUID NOT NULL REFERENCES sales_orders(order_id),
    idempotency_key VARCHAR(200) NOT NULL UNIQUE,
    refund_total_vnd NUMERIC(14,0) NOT NULL DEFAULT 0 CHECK (refund_total_vnd >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS sales_return_items (
    return_item_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    return_id UUID NOT NULL REFERENCES sales_returns(return_id) ON DELETE RESTRICT,
    order_item_id UUID NOT NULL REFERENCES sales_order_items(order_item_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    refund_amount_vnd NUMERIC(14,0) NOT NULL CHECK (refund_amount_vnd >= 0),
    restockable BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (return_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS inventory_movements (
    movement_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    operation_id UUID NOT NULL,
    idempotency_key VARCHAR(200) NOT NULL,
    store_id UUID NOT NULL REFERENCES stores(store_id),
    product_id UUID NOT NULL REFERENCES products(product_id),
    movement_type movement_type_enum NOT NULL,
    quantity_delta INTEGER NOT NULL CHECK (quantity_delta <> 0),
    order_id UUID REFERENCES sales_orders(order_id),
    return_id UUID REFERENCES sales_returns(return_id),
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (idempotency_key, store_id, product_id)
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    scope VARCHAR(100) NOT NULL,
    key VARCHAR(200) NOT NULL,
    request_hash CHAR(64) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'COMPLETED' CHECK (status IN ('PROCESSING', 'COMPLETED')),
    result_type VARCHAR(50),
    result_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (scope, key)
);

CREATE INDEX IF NOT EXISTS idx_products_category ON products(category_id);
CREATE INDEX IF NOT EXISTS idx_balances_updated ON inventory_balances(updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_movements_store_product ON inventory_movements(store_id, product_id, occurred_at DESC);
CREATE INDEX IF NOT EXISTS idx_order_customer_created ON sales_orders(customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_return_order ON sales_returns(order_id, created_at DESC);

CREATE OR REPLACE FUNCTION enforce_return_quantity() RETURNS TRIGGER AS $$
DECLARE purchased INTEGER; already_returned INTEGER;
BEGIN
  SELECT quantity INTO purchased FROM sales_order_items WHERE order_item_id = NEW.order_item_id FOR UPDATE;
  SELECT COALESCE(SUM(quantity), 0) INTO already_returned
    FROM sales_return_items WHERE order_item_id = NEW.order_item_id AND return_item_id <> NEW.return_item_id;
  IF purchased IS NULL OR already_returned + NEW.quantity > purchased THEN
    RAISE EXCEPTION 'RETURN_EXCEEDS_PURCHASED' USING ERRCODE = '23514';
  END IF;
  RETURN NEW;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_return_quantity ON sales_return_items;
CREATE TRIGGER trg_return_quantity BEFORE INSERT OR UPDATE ON sales_return_items
FOR EACH ROW EXECUTE FUNCTION enforce_return_quantity();
