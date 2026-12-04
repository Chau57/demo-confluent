#!/usr/bin/env python3
"""Turn Flink replenishment requests into stock transfers.

Reads the upsert topic `replenishment.requests` (Avro, key = to_store_id + product_id) and calls
`POST /api/replenishment/requests`, so FastAPI stays the only writer of operational data.

* The recommendation is a signal, not a decision. Only the store and the product are sent; the
  backend re-reads the store balance, the open transfers and the DC balance and computes the
  quantity itself. A stale, lagging or replayed recommendation therefore cannot create a transfer
  the store no longer needs.
* At-least-once: the offset is committed only after the request was handled.
* Idempotent: the Idempotency-Key is `replen:{store}:{product}:{source_version}` and protects one
  business operation (decide for this store and product at this store version). The payload does
  not contain the suggested quantity or the DC stock, so a changed recommendation under the same
  key is never an idempotency conflict. The partial unique index on stock_transfers still allows
  only one open transfer per store and product.
* Recovery: if a transfer is already open (for example it could not ship because the DC was empty),
  the backend returns it and `--auto-advance` resumes it from its current status. Failures are
  classified: network or 5xx is retried, a DC without stock is deferred (the transfer stays open and
  is resumed by the next recommendation, which Flink emits when the DC is restocked), a transfer that
  somebody else already advanced is done, everything else is rejected and needs a person.
* Tombstones (null value) mean the store was replenished and are skipped.
* `--auto-advance` also ships and receives the transfer, which closes the loop for a demo:
  receive -> inventory_balances changes -> CDC -> Flink retracts the request.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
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


def step_key(transfer_id: str, step: str) -> str:
    """Ship and receive are keyed by the transfer, whichever recommendation reached it."""
    return f"replen-{step}:{transfer_id}"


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


NEXT_STEP = {"REQUESTED": ("ship", "receive"), "SHIPPED": ("receive",)}


def advance(transfer: Mapping[str, Any], http: Any, base_url: str) -> str:
    """Ship and receive an open transfer from wherever it currently is."""
    transfer_id = transfer["transfer_id"]
    for step in NEXT_STEP.get(transfer["status"], ()):
        response = post(http, base_url, f"/transfers/{transfer_id}/{step}", step_key(transfer_id, step))
        if response.status_code >= 500:
            raise RetryableError(f"API returned {response.status_code} on {step}")
        code = error_code(response)
        if response.status_code == 422 and code == "INSUFFICIENT_STOCK":
            log.warning("%s deferred: the distribution center lacks stock; the transfer stays open", step)
            return "deferred"
        if response.status_code == 409 and code == "TRANSFER_INVALID_STATE":
            return "duplicate"  # somebody else already moved it on
        if response.status_code >= 400:
            log.warning("%s rejected: status=%s code=%s", step, response.status_code, code)
            return "rejected"
    return "completed"


def handle_request(
    key: Mapping[str, Any] | None, value: Mapping[str, Any] | None, http: Any, base_url: str,
    auto_advance: bool = False,
) -> str:
    """Handle one record and return what happened.

    skipped, not_needed, created, duplicate, completed, deferred or rejected.
    """
    if not key or value is None:
        return "skipped"  # tombstone: the store no longer needs stock
    store_id, product_id = key["to_store_id"], key["product_id"]
    if not value.get("source_dc_id") or (value.get("suggested_qty") or 0) <= 0:
        return "skipped"

    response = post(
        http, base_url, "/replenishment/requests",
        idempotency_key(store_id, product_id, value["source_version"]),
        {"store_id": store_id, "product_id": product_id},
    )
    code = error_code(response)
    if response.status_code == 409 and code == "TRANSFER_ALREADY_OPEN":
        raise RetryableError("a concurrent request opened a transfer; read it back")
    if response.status_code >= 500:
        raise RetryableError(f"API returned {response.status_code}")
    if response.status_code >= 400:
        log.warning("request rejected: status=%s code=%s", response.status_code, code)
        return "rejected"

    result = response.json()
    if result["outcome"] == "NOT_NEEDED":
        log.info("not needed: %s", result.get("reason"))
        return "not_needed"
    existing = result["outcome"] == "EXISTING" or result.get("replayed")
    if not auto_advance:
        return "duplicate" if existing else "created"
    if result["transfer"]["status"] not in NEXT_STEP:
        return "duplicate"  # a replay of a transfer that is already received or cancelled
    return advance(result["transfer"], http, base_url)


def recover_open_transfers(http: Any, base_url: str, auto_advance: bool = False) -> dict[str, int]:
    """Discover recoverable REQUESTED and SHIPPED transfers and resume them."""
    if not auto_advance:
        return {}
    recovery_counts: dict[str, int] = {}
    for status in ("REQUESTED", "SHIPPED"):
        try:
            resp = http.get(f"{base_url}/transfers?status={status}&limit=500", timeout=REQUEST_TIMEOUT_SECONDS)
            if resp.status_code != 200:
                log.warning("Failed to query %s transfers for recovery: status=%s", status, resp.status_code)
                continue
            transfers = resp.json()
            for transfer in transfers:
                outcome = advance(transfer, http, base_url)
                recovery_counts[f"recovered_{outcome}"] = recovery_counts.get(f"recovered_{outcome}", 0) + 1
                log.info("Recovery %s transfer=%s status=%s", outcome, transfer.get("transfer_id"), status)
        except Exception as exc:
            log.warning("Transfer recovery sweep error for %s: %s", status, exc)
    return recovery_counts


def run(args: argparse.Namespace) -> dict[str, int]:
    import requests
    from confluent_kafka import Consumer, KafkaException
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    running = True

    def _stop_signal(sig, frame):
        nonlocal running
        log.info("Shutdown signal received (%s), finishing current batch...", sig)
        running = False

    try:
        signal.signal(signal.SIGINT, _stop_signal)
        signal.signal(signal.SIGTERM, _stop_signal)
    except (ValueError, AttributeError):
        pass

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
    last_recovery = 0.0
    retry_attempts = 0

    try:
        # Run initial recovery sweep for any unfinished open transfers from prior runs
        if args.auto_advance:
            rec_counts = recover_open_transfers(http, args.api_url, args.auto_advance)
            for k, v in rec_counts.items():
                counts[k] = counts.get(k, 0) + v
            last_recovery = time.monotonic()

        consumer.subscribe([args.topic])
        while running:
            # Periodic recovery check if configured
            if args.auto_advance and args.recovery_interval > 0:
                if time.monotonic() - last_recovery >= args.recovery_interval:
                    rec_counts = recover_open_transfers(http, args.api_url, args.auto_advance)
                    for k, v in rec_counts.items():
                        counts[k] = counts.get(k, 0) + v
                    last_recovery = time.monotonic()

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
                retry_attempts = 0
            except RetryableError as exc:
                retry_attempts += 1
                backoff = min(args.max_retry_delay, args.retry_delay * (2 ** min(retry_attempts - 1, 4)))
                log.warning("%s; retry attempt %d in %.1fs", exc, retry_attempts, backoff)
                consumer.seek(message.topic_partition())
                time.sleep(backoff)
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
    parser.add_argument("--max-retry-delay", type=float, default=30.0)
    parser.add_argument("--recovery-interval", type=float, default=30.0, help="seconds between transfer recovery sweeps (0 to disable periodic)")
    return parser.parse_args()


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    counts = run(parse_args())
    print(json.dumps({"status": "DONE", "outcomes": counts}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
