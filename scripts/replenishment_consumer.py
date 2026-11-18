#!/usr/bin/env python3
"""Turn Flink replenishment requests into stock transfers.

Reads the upsert topic `replenishment.requests` (Avro, key = to_store_id + product_id) and calls
`POST /api/transfers` for every live key, so FastAPI stays the only writer of operational data.

* At-least-once: the offset is committed only after the request was handled.
* Idempotent: the Idempotency-Key is `replen:{store}:{product}:{source_version}`, so a replay of the
  same low-stock reading returns the original transfer, and a new shortage (new source_version)
  is a new request. The partial unique index on stock_transfers rejects a second open transfer
  for the same store and product with 409 TRANSFER_ALREADY_OPEN, which is treated as done.
* Tombstones (null value) mean the store was replenished and are skipped.
* `--auto-advance` also ships and receives the transfer, which closes the loop for a demo:
  receive -> inventory_balances changes -> CDC -> Flink retracts the request.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.kafka_smoke import build_client_config  # noqa: E402

TOPIC = "replenishment.requests"
GROUP_ID = "retailsync-replenishment-consumer"
REQUEST_TIMEOUT_SECONDS = 10

log = logging.getLogger("replenishment")


class RetryableError(RuntimeError):
    """The request could not be handled now; leave the offset uncommitted and try again."""


def load_environment() -> dict[str, str]:
    """Process environment, with infrastructure/.env and .env filling in what is missing."""
    from dotenv import dotenv_values

    values: dict[str, str] = {}
    for path in (ROOT / "infrastructure" / ".env", ROOT / ".env"):
        if path.exists():
            values.update({k: v for k, v in dotenv_values(path).items() if v is not None})
    values.update(os.environ)
    return values


def schema_registry_config(environment: Mapping[str, str]) -> dict[str, str]:
    config = {"url": environment.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")}
    key, secret = environment.get("SCHEMA_REGISTRY_API_KEY"), environment.get("SCHEMA_REGISTRY_API_SECRET")
    if key and secret:
        config["basic.auth.user.info"] = f"{key}:{secret}"
    return config


def idempotency_key(store_id: str, product_id: str, source_version: int) -> str:
    return f"replen:{store_id}:{product_id}:{source_version}"


def post(http: Any, base_url: str, path: str, key: str, body: dict | None = None) -> Any:
    try:
        return http.post(
            f"{base_url}{path}", json=body, headers={"Idempotency-Key": key}, timeout=REQUEST_TIMEOUT_SECONDS
        )
    except Exception as exc:  # network errors: API down or restarting
        raise RetryableError(f"API unreachable: {type(exc).__name__}") from exc


def error_code(response: Any) -> str | None:
    try:
        return response.json().get("code")
    except Exception:
        return None


def handle_request(
    key: Mapping[str, Any] | None, value: Mapping[str, Any] | None, http: Any, base_url: str,
    auto_advance: bool = False,
) -> str:
    """Handle one record and return what happened: skipped, created, duplicate, rejected or completed."""
    if not key or value is None:
        return "skipped"  # tombstone: the store no longer needs stock
    store_id, product_id = key["to_store_id"], key["product_id"]
    quantity = value.get("suggested_qty") or 0
    if not value.get("source_dc_id") or quantity <= 0:
        return "skipped"

    request_key = idempotency_key(store_id, product_id, value["source_version"])
    response = post(http, base_url, "/transfers", request_key, {
        "from_node_id": value["source_dc_id"], "to_node_id": store_id,
        "product_id": product_id, "quantity": quantity,
    })
    if response.status_code == 409 and error_code(response) == "TRANSFER_ALREADY_OPEN":
        return "duplicate"
    if response.status_code >= 500:
        raise RetryableError(f"API returned {response.status_code}")
    if response.status_code >= 400:
        log.warning("request rejected: status=%s code=%s", response.status_code, error_code(response))
        return "rejected"
    if not auto_advance:
        return "created"

    transfer_id = response.json()["transfer_id"]
    for step in ("ship", "receive"):
        response = post(http, base_url, f"/transfers/{transfer_id}/{step}", f"{request_key}:{step}")
        if response.status_code >= 500:
            raise RetryableError(f"API returned {response.status_code} on {step}")
        if response.status_code >= 400:
            log.warning("%s rejected: status=%s code=%s", step, response.status_code, error_code(response))
            return "rejected"
    return "completed"


def run(args: argparse.Namespace) -> dict[str, int]:
    import requests
    from confluent_kafka import Consumer, KafkaException
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    environment = load_environment()
    registry = SchemaRegistryClient(schema_registry_config(environment))
    decode = AvroDeserializer(registry)
    consumer = Consumer({
        **build_client_config(environment),
        "group.id": args.group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    counts: dict[str, int] = {}
    idle_deadline = time.monotonic() + args.idle_timeout
    http = requests.Session()
    try:
        consumer.subscribe([args.topic])
        while True:
            message = consumer.poll(1.0)
            if message is None:
                if args.once and time.monotonic() > idle_deadline:
                    break
                continue
            if message.error():
                raise KafkaException(message.error())
            idle_deadline = time.monotonic() + args.idle_timeout
            key = decode(message.key(), SerializationContext(message.topic(), MessageField.KEY))
            value = decode(message.value(), SerializationContext(message.topic(), MessageField.VALUE))
            try:
                outcome = handle_request(key, value, http, args.api_url, args.auto_advance)
            except RetryableError as exc:
                log.warning("%s; retrying in %ss", exc, args.retry_delay)
                consumer.seek(message.topic_partition())
                time.sleep(args.retry_delay)
                continue
            counts[outcome] = counts.get(outcome, 0) + 1
            log.info("%s store=%s product=%s", outcome, (key or {}).get("to_store_id"), (key or {}).get("product_id"))
            consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create stock transfers from replenishment.requests.")
    parser.add_argument("--api-url", default=os.environ.get("REPLENISHMENT_API_URL", "http://127.0.0.1:8000/api"))
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument("--group-id", default=GROUP_ID)
    parser.add_argument("--auto-advance", action="store_true", help="also ship and receive each transfer")
    parser.add_argument("--once", action="store_true", help="exit after the topic has been idle")
    parser.add_argument("--idle-timeout", type=float, default=15.0)
    parser.add_argument("--retry-delay", type=float, default=3.0)
    return parser.parse_args()


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    counts = run(parse_args())
    print(json.dumps({"status": "DONE", "outcomes": counts}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
