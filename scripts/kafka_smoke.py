#!/usr/bin/env python3
"""Create a topic, produce one event, and consume it with Confluent's Python client."""

from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from collections.abc import Mapping
from typing import Any


def build_client_config(environment: Mapping[str, str]) -> dict[str, Any]:
    """Build a librdkafka config for local Kafka or Confluent Cloud."""
    config: dict[str, Any] = {
        "bootstrap.servers": environment.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "client.id": environment.get("KAFKA_CLIENT_ID", "retailsync-python-smoke"),
    }
    security_protocol = environment.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").upper()
    config["security.protocol"] = security_protocol

    if security_protocol.startswith("SASL"):
        username = environment.get("KAFKA_SASL_USERNAME", "")
        password = environment.get("KAFKA_SASL_PASSWORD", "")
        if not username or not password:
            raise ValueError(
                "KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD are required for SASL"
            )
        config.update(
            {
                "sasl.mechanisms": environment.get("KAFKA_SASL_MECHANISM", "PLAIN"),
                "sasl.username": username,
                "sasl.password": password,
            }
        )

    ca_location = environment.get("KAFKA_SSL_CA_LOCATION", "")
    if ca_location:
        config["ssl.ca.location"] = ca_location
    return config


def ensure_topic(
    admin: Any, topic: str, timeout: float, replication_factor: int = 1
) -> None:
    from confluent_kafka.admin import NewTopic

    if topic in admin.list_topics(timeout=timeout).topics:
        return
    future = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=replication_factor)]
    )[topic]
    try:
        future.result(timeout=timeout)
    except Exception:
        if topic not in admin.list_topics(timeout=timeout).topics:
            raise


def run_smoke(topic: str, timeout: float) -> dict[str, Any]:
    from confluent_kafka import Consumer, KafkaException, Producer
    from confluent_kafka.admin import AdminClient

    base_config = build_client_config(os.environ)
    admin = AdminClient(base_config)
    ensure_topic(
        admin, topic, timeout, int(os.environ.get("KAFKA_REPLICATION_FACTOR", "1"))
    )

    event_id = str(uuid.uuid4())
    event = {
        "event_id": event_id,
        "event_type": "RetailSyncPythonSmokeTest",
        "occurred_at_epoch_ms": int(time.time() * 1000),
    }
    delivery_errors: list[str] = []

    def delivery_report(error: Any, message: Any) -> None:
        if error is not None:
            delivery_errors.append(str(error))

    producer = Producer(base_config)
    producer.produce(
        topic,
        key=event_id.encode("utf-8"),
        value=json.dumps(event, separators=(",", ":")).encode("utf-8"),
        on_delivery=delivery_report,
    )
    remaining = producer.flush(timeout)
    if remaining or delivery_errors:
        raise RuntimeError(
            f"Kafka delivery failed: remaining={remaining}, errors={delivery_errors}"
        )

    consumer_config = {
        **base_config,
        "group.id": f"retailsync-python-smoke-{event_id}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    consumer = Consumer(consumer_config)
    deadline = time.monotonic() + timeout
    try:
        consumer.subscribe([topic])
        while time.monotonic() < deadline:
            message = consumer.poll(min(1.0, max(0.1, deadline - time.monotonic())))
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            value = json.loads(message.value().decode("utf-8"))
            if value.get("event_id") == event_id:
                return value
    finally:
        consumer.close()
    raise TimeoutError(f"Did not consume event {event_id} within {timeout:g}s")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Verify Kafka with confluent-kafka Producer, Consumer, and AdminClient."
    )
    parser.add_argument("--topic", default="retailsync.python-smoke")
    parser.add_argument("--timeout", type=float, default=20.0)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    event = run_smoke(args.topic, args.timeout)
    print(json.dumps({"status": "PASS", "topic": args.topic, "event": event}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
