-- =============================================================
-- RetailSync Flink (Confluent Cloud) 01: Inventory Availability (SPEC-004)
-- Same logic as confluent/flink/01_inventory_availability.sql, written for
-- Confluent Cloud for Apache Flink: the CDC topics are already tables in the
-- catalog (derived from Schema Registry), so only the output table is declared.
-- Statements are submitted one by one by confluent/scripts/deploy_flink_cloud.py.
-- =============================================================

CREATE TABLE IF NOT EXISTS `inventory.availability` (
    store_id STRING NOT NULL,
    product_id STRING NOT NULL,
    quantity INT,
    status STRING,
    source_version BIGINT,
    as_of TIMESTAMP_LTZ(3),
    PRIMARY KEY (store_id, product_id) NOT ENFORCED
) DISTRIBUTED BY HASH (store_id, product_id) INTO 6 BUCKETS
WITH (
    'changelog.mode' = 'upsert',
    'kafka.cleanup-policy' = 'compact',
    'key.format' = 'avro-registry',
    'value.format' = 'avro-registry'
);

INSERT INTO `inventory.availability`
SELECT
    b.store_id,
    b.product_id,
    b.quantity,
    CASE
        WHEN b.quantity <= 0 THEN 'OUT_OF_STOCK'
        WHEN b.quantity <= COALESCE(p.low_stock_threshold, 10) THEN 'LOW_STOCK'
        ELSE 'IN_STOCK'
    END AS status,
    b.`version` AS source_version,
    b.`$rowtime` AS as_of
FROM `retailsync.cdc.inventory_balances` AS b
LEFT JOIN `retailsync.cdc.products` AS p
    ON b.product_id = p.product_id;
