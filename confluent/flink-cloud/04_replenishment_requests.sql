-- =============================================================
-- RetailSync Flink (Confluent Cloud) 04: Replenishment Requests
-- Same logic as confluent/flink/04_replenishment_requests.sql.
--
-- One row per (store, product) that is at or below its low-stock threshold while the
-- distribution center still holds stock. suggested_qty refills the store to twice its
-- threshold, capped by what the DC holds. The sink is an upsert topic, so when a store
-- is replenished (or the DC runs dry) the key is retracted and a tombstone is written.
-- Unlike inventory.low_stock_alerts this is not one event per balance version: a repeated
-- low reading updates the same key, and duplicate prevention for the transfer itself is
-- the partial unique index on stock_transfers.
--
-- Do not pre-create the replenishment.requests topic: the catalog would infer an append
-- table from it and CREATE TABLE IF NOT EXISTS would then do nothing.
-- =============================================================

CREATE TABLE IF NOT EXISTS `replenishment.requests` (
    to_store_id STRING NOT NULL,
    product_id STRING NOT NULL,
    source_dc_id STRING,
    store_quantity INT,
    low_stock_threshold INT,
    dc_quantity INT,
    suggested_qty INT,
    source_version BIGINT,
    as_of TIMESTAMP_LTZ(3),
    PRIMARY KEY (to_store_id, product_id) NOT ENFORCED
) DISTRIBUTED BY HASH (to_store_id, product_id) INTO 1 BUCKETS
WITH (
    'changelog.mode' = 'upsert',
    'kafka.cleanup-policy' = 'compact',
    'key.format' = 'avro-registry',
    'value.format' = 'avro-registry'
);

INSERT INTO `replenishment.requests`
SELECT
    b.store_id AS to_store_id,
    b.product_id,
    d.store_id AS source_dc_id,
    b.quantity AS store_quantity,
    p.low_stock_threshold,
    d.quantity AS dc_quantity,
    LEAST(2 * p.low_stock_threshold - b.quantity, d.quantity) AS suggested_qty,
    b.`version` AS source_version,
    b.`$rowtime` AS as_of
FROM `retailsync.cdc.inventory_balances` AS b
JOIN `retailsync.cdc.stores` AS s
    ON b.store_id = s.store_id AND s.node_type = 'STORE'
JOIN `retailsync.cdc.products` AS p
    ON b.product_id = p.product_id
JOIN `retailsync.cdc.inventory_balances` AS d
    ON d.product_id = b.product_id
JOIN `retailsync.cdc.stores` AS dc
    ON d.store_id = dc.store_id AND dc.node_type = 'DC'
WHERE b.quantity <= p.low_stock_threshold
  AND d.quantity > 0
  AND s.active = TRUE
  AND dc.active = TRUE
  AND p.active = TRUE;
