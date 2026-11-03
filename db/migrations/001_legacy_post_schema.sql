DO $$ BEGIN
  IF to_regclass('public.inventory_movements') IS NOT NULL THEN
    ALTER TABLE inventory_movements ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(200);
    UPDATE inventory_movements SET idempotency_key = operation_id::text
      WHERE idempotency_key IS NULL;
    ALTER TABLE inventory_movements ALTER COLUMN idempotency_key SET NOT NULL;
    ALTER TABLE inventory_movements ADD COLUMN IF NOT EXISTS order_id UUID REFERENCES sales_orders(order_id);
    ALTER TABLE inventory_movements ADD COLUMN IF NOT EXISTS return_id UUID REFERENCES sales_returns(return_id);
    CREATE UNIQUE INDEX IF NOT EXISTS uq_movement_request_product
      ON inventory_movements(idempotency_key, store_id, product_id);
  END IF;
END $$;
