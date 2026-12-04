-- =============================================================
-- RetailSync Flink (Confluent Cloud) 02: Low Stock Alerts (SPEC-004)
-- Same logic as confluent/flink/02_low_stock_alerts.sql.
--
-- This is the CURRENT low-stock STATE, not an event history. One row per (store, product) that
-- is at or below its threshold: alert_id = store:product, so a further sale updates the row in
-- place (LOW_STOCK -> OUT_OF_STOCK) instead of adding one per inventory version, and the key is
-- retracted (the sink deletes the row) once the store is back above the threshold.
-- old_status is NULL because this job does not keep the previous status. A transition history
-- needs a separate append-only job with explicit previous-state tracking (SPEC-004 section 2.2).
-- =============================================================

CREATE TABLE IF NOT EXISTS `inventory.low_stock_alerts` (
    alert_id STRING NOT NULL,
    store_id STRING,
    product_id STRING,
    old_status STRING,
    new_status STRING,
    quantity INT,
    low_stock_threshold INT,
    alert_time TIMESTAMP_LTZ(3),
    PRIMARY KEY (alert_id) NOT ENFORCED
) DISTRIBUTED BY HASH (alert_id) INTO 1 BUCKETS
WITH (
    'changelog.mode' = 'upsert',
    'kafka.cleanup-policy' = 'delete',
    'kafka.retention.time' = '7 d',
    'key.format' = 'avro-registry',
    'value.format' = 'avro-registry'
);

INSERT INTO `inventory.low_stock_alerts`
SELECT
    CONCAT(b.store_id, ':', b.product_id) AS alert_id,
    b.store_id,
    b.product_id,
    CAST(NULL AS STRING) AS old_status,
    CASE
        WHEN b.quantity <= 0 THEN 'OUT_OF_STOCK'
        ELSE 'LOW_STOCK'
    END AS new_status,
    b.quantity,
    COALESCE(p.low_stock_threshold, 10) AS low_stock_threshold,
    b.`$rowtime` AS alert_time
FROM `retailsync.cdc.inventory_balances` AS b
JOIN `retailsync.cdc.products` AS p
    ON b.product_id = p.product_id
WHERE b.quantity <= COALESCE(p.low_stock_threshold, 10);
