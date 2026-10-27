"""
backend/flink_feed.py
─────────────────────
Background Kafka consumers that mirror the two Flink output topics into memory:

  inventory.availability  (upsert-kafka, key = {store_id, product_id})  → latest value per key
  inventory.alerts        (upsert-kafka, same key)                      → last 20 alerts

Serving the dashboard from this cache keeps the API fast (no per-request
consumer start-up) and degrades gracefully: if Kafka / Flink is not running the
cache is simply empty and the consumer retries quietly in the background.
"""

import asyncio
import json
import logging
from collections import deque
from typing import Any

from aiokafka import AIOKafkaConsumer

from config import settings

logger = logging.getLogger(__name__)

AVAILABILITY_TOPIC = "inventory.availability"
ALERTS_TOPIC = "inventory.alerts"
MAX_ALERTS = 20
RETRY_DELAY_S = 10

# (store_id, product_id) → value dict
_availability: dict[tuple[str, str], dict[str, Any]] = {}
_alerts: deque[dict[str, Any]] = deque(maxlen=MAX_ALERTS)

_tasks: list[asyncio.Task] = []


def get_availability() -> list[dict[str, Any]]:
    return list(_availability.values())


def get_alerts() -> list[dict[str, Any]]:
    """Newest first."""
    return list(reversed(_alerts))


def _decode(raw: bytes | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


def _key_of(msg_key: bytes | None, value: dict[str, Any] | None) -> tuple[str, str] | None:
    source = _decode(msg_key) or value
    if not source or "store_id" not in source or "product_id" not in source:
        return None
    return str(source["store_id"]), str(source["product_id"])


async def _consume(topic: str, group: str) -> None:
    """Consume `topic` from the beginning forever, reconnecting on failure."""
    while True:
        consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=group,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            request_timeout_ms=5000,
        )
        try:
            await consumer.start()
            logger.info("Flink feed connected to %s", topic)
            async for msg in consumer:
                value = _decode(msg.value)
                key = _key_of(msg.key, value)
                if topic == AVAILABILITY_TOPIC:
                    if key is None:
                        continue
                    if value is None:  # tombstone
                        _availability.pop(key, None)
                    else:
                        _availability[key] = value
                elif value is not None:
                    _alerts.append(value)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Kafka/Flink not up yet is a normal state in earlier phases
            logger.info("Flink feed for %s unavailable (%s); retrying in %ss", topic, type(exc).__name__, RETRY_DELAY_S)
        finally:
            try:
                await consumer.stop()
            except Exception:
                pass
        await asyncio.sleep(RETRY_DELAY_S)


def start() -> None:
    if _tasks:
        return
    _tasks.append(asyncio.create_task(_consume(AVAILABILITY_TOPIC, "dashboard-availability")))
    _tasks.append(asyncio.create_task(_consume(ALERTS_TOPIC, "dashboard-alerts")))


async def stop() -> None:
    for task in _tasks:
        task.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    _tasks.clear()
