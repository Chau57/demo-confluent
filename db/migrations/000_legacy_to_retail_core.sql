-- Compatibility bridge for databases initialized by the pre-Alembic inventory demo.
CREATE EXTENSION IF NOT EXISTS "pgcrypto";
CREATE TABLE IF NOT EXISTS categories (
    category_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DO $$ BEGIN
  IF to_regclass('public.products') IS NOT NULL THEN
    INSERT INTO categories(name)
      SELECT DISTINCT COALESCE(NULLIF(category, ''), 'UNCATEGORIZED') FROM products
      ON CONFLICT(name) DO NOTHING;
    ALTER TABLE products ADD COLUMN IF NOT EXISTS category_id UUID;
    UPDATE products p SET category_id = c.category_id
      FROM categories c
      WHERE c.name = COALESCE(NULLIF(p.category, ''), 'UNCATEGORIZED')
        AND p.category_id IS NULL;
    ALTER TABLE products ALTER COLUMN category_id SET NOT NULL;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'products_category_id_fkey') THEN
      ALTER TABLE products ADD CONSTRAINT products_category_id_fkey
        FOREIGN KEY(category_id) REFERENCES categories(category_id);
    END IF;
    ALTER TABLE products ALTER COLUMN unit_price TYPE NUMERIC(14,0) USING ROUND(unit_price);
    ALTER TABLE products ADD COLUMN IF NOT EXISTS low_stock_threshold INTEGER NOT NULL DEFAULT 10;
    ALTER TABLE products ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE;
    ALTER TABLE products ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();
  END IF;

  IF to_regclass('public.stores') IS NOT NULL THEN
    ALTER TABLE stores ADD COLUMN IF NOT EXISTS code VARCHAR(30);
    ALTER TABLE stores ADD COLUMN IF NOT EXISTS name VARCHAR(100);
    ALTER TABLE stores ADD COLUMN IF NOT EXISTS active BOOLEAN NOT NULL DEFAULT TRUE;
    UPDATE stores SET code = 'STORE-' || UPPER(SUBSTRING(store_id::text, 1, 8))
      WHERE code IS NULL;
    UPDATE stores SET name = store_name WHERE name IS NULL;
    ALTER TABLE stores ALTER COLUMN code SET NOT NULL;
    ALTER TABLE stores ALTER COLUMN name SET NOT NULL;
    CREATE UNIQUE INDEX IF NOT EXISTS uq_stores_code ON stores(code);
  END IF;

  IF EXISTS (SELECT 1 FROM pg_type WHERE typname = 'movement_type_enum') THEN
    IF EXISTS (SELECT 1 FROM pg_enum e JOIN pg_type t ON t.oid=e.enumtypid WHERE t.typname='movement_type_enum' AND e.enumlabel='sale') THEN
      ALTER TYPE movement_type_enum RENAME VALUE 'sale' TO 'SALE';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_enum e JOIN pg_type t ON t.oid=e.enumtypid WHERE t.typname='movement_type_enum' AND e.enumlabel='restock') THEN
      ALTER TYPE movement_type_enum RENAME VALUE 'restock' TO 'RESTOCK';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_enum e JOIN pg_type t ON t.oid=e.enumtypid WHERE t.typname='movement_type_enum' AND e.enumlabel='return') THEN
      ALTER TYPE movement_type_enum RENAME VALUE 'return' TO 'RETURN';
    END IF;
  END IF;
END $$;
