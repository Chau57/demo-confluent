-- =============================================================
--  RETAIL INVENTORY — CORE SCHEMA
--  Used by the source DB and Confluent-target DB.
--  CDC replication keeps all three in sync.
-- =============================================================

-- ── Extensions ───────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS "pgcrypto";   -- gen_random_uuid()

-- ── products ─────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS products (
    product_id  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    sku         VARCHAR(50) NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    category    VARCHAR(100),
    unit_price  NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── stores ───────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS stores (
    store_id    UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    store_name  VARCHAR(100) NOT NULL,
    location    VARCHAR(200),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ── inventory_balances ────────────────────────────────────────
--  One row per (store, product). Updated atomically with each movement.
CREATE TABLE IF NOT EXISTS inventory_balances (
    store_id    UUID    NOT NULL REFERENCES stores(store_id),
    product_id  UUID    NOT NULL REFERENCES products(product_id),
    quantity    INTEGER NOT NULL DEFAULT 0 CHECK (quantity >= 0),
    version     BIGINT  NOT NULL DEFAULT 1,   -- optimistic-lock counter
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (store_id, product_id)
);

-- ── inventory_movements ───────────────────────────────────────
--  Append-only event log.  quantity_delta is negative for sales/returns-out.
CREATE TYPE movement_type_enum AS ENUM (
    'sale',
    'restock',
    'transfer_in',
    'transfer_out',
    'return'
);

CREATE TABLE IF NOT EXISTS inventory_movements (
    movement_id    UUID               PRIMARY KEY DEFAULT gen_random_uuid(),
    operation_id   UUID               NOT NULL,          -- idempotency key (client-supplied)
    store_id       UUID               NOT NULL REFERENCES stores(store_id),
    product_id     UUID               NOT NULL REFERENCES products(product_id),
    movement_type  movement_type_enum NOT NULL,
    quantity_delta INTEGER            NOT NULL,           -- positive = stock in, negative = stock out
    occurred_at    TIMESTAMPTZ        NOT NULL DEFAULT NOW(),
    created_at     TIMESTAMPTZ        NOT NULL DEFAULT NOW()
);

-- Prevent duplicate replays of the same client operation per store+product
CREATE UNIQUE INDEX IF NOT EXISTS uq_operation_store_product
    ON inventory_movements (operation_id, store_id, product_id);

-- ── Indexes ───────────────────────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_movements_store_product
    ON inventory_movements (store_id, product_id, occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_movements_occurred_at
    ON inventory_movements (occurred_at DESC);

CREATE INDEX IF NOT EXISTS idx_balances_updated
    ON inventory_balances (updated_at DESC);
