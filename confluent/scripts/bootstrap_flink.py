#!/usr/bin/env python3
"""
confluent/scripts/bootstrap_flink.py
─────────────────────────────────────
Publishes one opening-balance record per (store, product) to the Kafka topic
`inventory.opening_balances` (JSON). Flink adds these to SUM(quantity_delta) from
`inventory.inventory_movements`, so available_quantity starts equal to the source.

opening_quantity = inventory_balances.quantity - SUM(inventory_movements.quantity_delta)

A separate topic is used because `inventory.inventory_movements` is Avro, written by
Debezium and read by the JDBC sink; JSON records there would break both.

Run it ONCE, before starting the Flink jobs and while no sells/restocks are in flight.
It refuses to run when the topic already has records, to avoid double counting.
"""

import json
import os
import sys
from pathlib import Path

import psycopg2
from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer, TopicPartition

env_path = Path(__file__).resolve().parents[2] / ".env"
if env_path.exists():
    load_dotenv(env_path)

SOURCE_DB_URL = os.getenv("SOURCE_DB_URL_SYNC") or os.getenv("SOURCE_DB_URL", "")
SOURCE_DB_URL = SOURCE_DB_URL.replace("+asyncpg", "")
if not SOURCE_DB_URL:
    sys.exit("SOURCE_DB_URL (or SOURCE_DB_URL_SYNC) is not set; see .env")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092").split(",")
TOPIC = "inventory.opening_balances"

OPENING_SQL = """
SELECT b.store_id, b.product_id,
       b.quantity - COALESCE(SUM(m.quantity_delta), 0) AS opening_quantity
FROM inventory_balances b
LEFT JOIN inventory_movements m
       ON m.store_id = b.store_id AND m.product_id = b.product_id
GROUP BY b.store_id, b.product_id, b.quantity
ORDER BY b.store_id, b.product_id
"""


def topic_is_empty() -> bool:
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    try:
        parts = consumer.partitions_for_topic(TOPIC)
        if not parts:
            return True
        tps = [TopicPartition(TOPIC, p) for p in parts]
        begin = consumer.beginning_offsets(tps)
        end = consumer.end_offsets(tps)
        return all(end[tp] == begin[tp] for tp in tps)
    finally:
        consumer.close()


def main() -> None:
    if not topic_is_empty():
        sys.exit(f"Topic '{TOPIC}' already has records; refusing to publish again (would double count).")

    conn = psycopg2.connect(SOURCE_DB_URL)
    try:
        with conn.cursor() as cur:
            cur.execute(OPENING_SQL)
            rows = cur.fetchall()
    finally:
        conn.close()
    print(f"Found {len(rows)} balance rows in source database.")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )
    try:
        for store_id, product_id, opening in rows:
            producer.send(
                TOPIC,
                key=f"{store_id}:{product_id}",
                value={"store_id": str(store_id), "product_id": str(product_id), "opening_quantity": int(opening)},
            )
        producer.flush()
    finally:
        producer.close()
    print(f"Published {len(rows)} records to '{TOPIC}'.")


if __name__ == "__main__":
    main()
