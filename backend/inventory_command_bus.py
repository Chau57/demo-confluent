"""Kafka command bus for real-time inventory operations.

FastAPI publishes commands to ``inventory.commands``.  A dedicated consumer
executes the command against PostgreSQL and publishes validated facts to
``inventory.events`` plus request/reply results to
``inventory.command-results``.

The in-process future registry is appropriate for this single-instance demo.
The result topic remains the durable audit trail and lets the architecture be
split into separate API and processor services later without changing event
contracts.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from config import settings

logger = logging.getLogger(__name__)

COMMANDS_TOPIC = "inventory.commands"
EVENTS_TOPIC = "inventory.events"
RESULTS_TOPIC = "inventory.command-results"
PROCESSOR_GROUP = "inventory-command-processor-v1"
RETRY_DELAY_S = 5

CommandHandler = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]


class CommandBusUnavailable(RuntimeError):
    pass


class CommandRejected(RuntimeError):
    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


_producer: AIOKafkaProducer | None = None
_consumer: AIOKafkaConsumer | None = None
_supervisor: asyncio.Task[None] | None = None
_ready = asyncio.Event()
_pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
_results: dict[str, dict[str, Any]] = {}


def _encode(value: dict[str, Any]) -> bytes:
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def _decode(value: bytes) -> dict[str, Any]:
    decoded = json.loads(value)
    if not isinstance(decoded, dict):
        raise ValueError("Kafka message must contain a JSON object")
    return decoded


async def start(handler: CommandHandler) -> None:
    """Start the supervised producer and command processor."""
    global _supervisor
    if _supervisor is None:
        _supervisor = asyncio.create_task(_supervise(handler))


async def stop() -> None:
    global _supervisor, _producer, _consumer
    if _supervisor is not None:
        _supervisor.cancel()
        await asyncio.gather(_supervisor, return_exceptions=True)
        _supervisor = None
    if _consumer is not None:
        await _consumer.stop()
        _consumer = None
    if _producer is not None:
        await _producer.stop()
        _producer = None
    _ready.clear()
    for future in _pending.values():
        if not future.done():
            future.set_exception(CommandBusUnavailable("Inventory command bus stopped"))
    _pending.clear()


async def _supervise(handler: CommandHandler) -> None:
    global _producer, _consumer
    while True:
        try:
            _producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka_bootstrap,
                value_serializer=_encode,
                key_serializer=lambda value: value.encode("utf-8"),
                enable_idempotence=True,
                request_timeout_ms=10_000,
            )
            _consumer = AIOKafkaConsumer(
                COMMANDS_TOPIC,
                bootstrap_servers=settings.kafka_bootstrap,
                group_id=PROCESSOR_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                value_deserializer=_decode,
                request_timeout_ms=10_000,
            )
            await _producer.start()
            await _consumer.start()
            _ready.set()
            logger.info("Inventory command bus connected to %s", settings.kafka_bootstrap)
            await _consume(handler)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Inventory command bus unavailable; retrying in %ss", RETRY_DELAY_S)
        finally:
            _ready.clear()
            if _consumer is not None:
                try:
                    await _consumer.stop()
                except Exception:
                    pass
                _consumer = None
            if _producer is not None:
                try:
                    await _producer.stop()
                except Exception:
                    pass
                _producer = None
        await asyncio.sleep(RETRY_DELAY_S)


async def _consume(handler: CommandHandler) -> None:
    assert _consumer is not None
    async for message in _consumer:
        command = message.value
        operation_id = str(command.get("operation_id", ""))
        try:
            outcome = await handler(command)
        except Exception:
            logger.exception("Unhandled inventory command failure: %s", operation_id)
            outcome = {
                "ok": False,
                "operation_id": operation_id,
                "status_code": 500,
                "detail": "Inventory command failed; see backend logs",
                "events": [],
            }

        events = outcome.pop("events", [])
        await _publish_outcome(outcome, events)
        _results[operation_id] = outcome
        future = _pending.pop(operation_id, None)
        if future is not None and not future.done():
            future.set_result(outcome)
        await _consumer.commit()


async def _publish_outcome(outcome: dict[str, Any], events: list[dict[str, Any]]) -> None:
    if _producer is None:
        raise CommandBusUnavailable("Kafka producer is not connected")
    for event in events:
        key = f"{event.get('store_id', '')}:{event.get('product_id', '')}"
        await _producer.send_and_wait(EVENTS_TOPIC, event, key=key)
    await _producer.send_and_wait(
        RESULTS_TOPIC,
        outcome,
        key=str(outcome.get("operation_id", "")),
    )


async def submit(
    operation_type: str,
    payload: dict[str, Any],
    *,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    """Publish a command and wait for its processed result."""
    try:
        await asyncio.wait_for(_ready.wait(), timeout=5.0)
    except asyncio.TimeoutError as exc:
        raise CommandBusUnavailable("Kafka command processor is not ready") from exc
    if _producer is None:
        raise CommandBusUnavailable("Kafka producer is not connected")

    operation_id = str(payload["operation_id"])
    command = {
        "operation_id": operation_id,
        "operation_type": operation_type,
        "payload": payload,
    }
    loop = asyncio.get_running_loop()
    future: asyncio.Future[dict[str, Any]] = loop.create_future()
    if operation_id in _pending:
        raise CommandRejected(409, "Duplicate operation_id is already pending")
    _pending[operation_id] = future
    key = str(payload.get("product_id") or operation_id)
    try:
        await _producer.send_and_wait(COMMANDS_TOPIC, command, key=key)
        outcome = await asyncio.wait_for(future, timeout=timeout_s)
    except asyncio.TimeoutError as exc:
        raise CommandBusUnavailable(
            f"Inventory command {operation_id} did not complete within {timeout_s:g}s"
        ) from exc
    finally:
        _pending.pop(operation_id, None)

    if not outcome.get("ok"):
        raise CommandRejected(
            int(outcome.get("status_code", 500)),
            str(outcome.get("detail", "Inventory command was rejected")),
        )
    return dict(outcome["response"])


def get_result(operation_id: str) -> dict[str, Any] | None:
    return _results.get(operation_id)


def status() -> dict[str, Any]:
    return {
        "ready": _ready.is_set(),
        "bootstrap_servers": settings.kafka_bootstrap,
        "commands_topic": COMMANDS_TOPIC,
        "events_topic": EVENTS_TOPIC,
        "results_topic": RESULTS_TOPIC,
        "pending_commands": len(_pending),
    }
