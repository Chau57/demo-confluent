"""Push inventory CDC and target-apply events to browsers over SSE."""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any, AsyncIterator

import asyncpg
from aiokafka import AIOKafkaConsumer
from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse
from sqlalchemy import text
from sqlalchemy.engine import make_url

from config import settings
from database import confluent_engine

logger = logging.getLogger(__name__)

BALANCE_TOPIC = "inventory.inventory_balances"
APPLICATION_EVENTS_TOPIC = "inventory.events"
TARGET_CHANNEL = "retailsync_inventory_applied"
RETRY_DELAY_S = 5
KEEPALIVE_S = 15

router = APIRouter(prefix="/events", tags=["Events"])

_subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
_tasks: list[asyncio.Task[None]] = []


def _publish(event: dict[str, Any]) -> None:
    event.setdefault("emitted_at", datetime.now(timezone.utc).isoformat())
    for queue in tuple(_subscribers):
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(event.copy())
        except asyncio.QueueFull:
            pass


async def _consume_inventory_topics() -> None:
    """Emit app-produced facts and downstream Debezium CDC events to browsers."""
    while True:
        consumer = AIOKafkaConsumer(
            BALANCE_TOPIC,
            APPLICATION_EVENTS_TOPIC,
            bootstrap_servers=settings.kafka_bootstrap,
            group_id=None,
            auto_offset_reset="latest",
            enable_auto_commit=False,
            request_timeout_ms=5000,
        )
        try:
            await consumer.start()
            logger.info("Inventory event feed connected to app and CDC topics")
            _publish({"stage": "kafka_connected", "topics": [APPLICATION_EVENTS_TOPIC, BALANCE_TOPIC]})
            async for message in consumer:
                event = {
                    "stage": "application_event_received" if message.topic == APPLICATION_EVENTS_TOPIC else "confluent_received",
                    "topic": message.topic,
                    "partition": message.partition,
                    "offset": message.offset,
                    "timestamp": message.timestamp,
                }
                if message.topic == APPLICATION_EVENTS_TOPIC and message.value:
                    try:
                        value = json.loads(message.value)
                        if isinstance(value, dict):
                            event.update(value)
                    except (ValueError, UnicodeDecodeError):
                        pass
                _publish(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Inventory Kafka feed unavailable (%s); retrying", type(exc).__name__)
            _publish({"stage": "kafka_reconnecting", "topics": [APPLICATION_EVENTS_TOPIC, BALANCE_TOPIC]})
        finally:
            try:
                await consumer.stop()
            except Exception:
                pass
        await asyncio.sleep(RETRY_DELAY_S)


async def _ensure_target_notification_trigger() -> None:
    """Install an AFTER trigger that reports commits made by the JDBC Sink."""
    function_sql = """
        CREATE OR REPLACE FUNCTION notify_retailsync_inventory_applied()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM pg_notify(
                'retailsync_inventory_applied',
                json_build_object(
                    'store_id', NEW.store_id,
                    'product_id', NEW.product_id,
                    'quantity', NEW.quantity,
                    'version', NEW.version,
                    'replicated_at', NEW.replicated_at
                )::text
            );
            RETURN NEW;
        END;
        $$
        """
    trigger_sql = """
        CREATE TRIGGER trg_notify_retailsync_inventory_applied
        AFTER INSERT OR UPDATE ON inventory_balances
        FOR EACH ROW EXECUTE FUNCTION notify_retailsync_inventory_applied()
        """
    async with confluent_engine.begin() as connection:
        await connection.execute(text(function_sql))
        result = await connection.execute(
            text(
                "SELECT EXISTS ("
                "SELECT 1 FROM pg_trigger "
                "WHERE tgname = 'trg_notify_retailsync_inventory_applied' "
                "AND tgrelid = 'inventory_balances'::regclass AND NOT tgisinternal"
                ")"
            )
        )
        if not result.scalar_one():
            await connection.execute(text(trigger_sql))


def _target_connection_kwargs() -> dict[str, Any]:
    url = make_url(settings.confluent_target_db_url)
    return {
        "host": url.host,
        "port": url.port or 5432,
        "user": url.username,
        "password": url.password,
        "database": url.database,
    }


async def _listen_for_target_applies() -> None:
    """Publish an event only after the Confluent target transaction commits."""
    while True:
        connection: asyncpg.Connection | None = None

        def on_notification(
            _connection: asyncpg.Connection,
            _pid: int,
            _channel: str,
            payload: str,
        ) -> None:
            try:
                detail = json.loads(payload)
            except json.JSONDecodeError:
                detail = {"payload": payload}
            _publish({"stage": "target_applied", **detail})

        try:
            await _ensure_target_notification_trigger()
            connection = await asyncpg.connect(**_target_connection_kwargs())
            await connection.add_listener(TARGET_CHANNEL, on_notification)
            logger.info("Listening for Confluent target commits on %s", TARGET_CHANNEL)
            _publish({"stage": "target_listener_connected"})
            while True:
                await asyncio.sleep(KEEPALIVE_S)
                await connection.execute("SELECT 1")
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("Target apply listener unavailable (%s); retrying", type(exc).__name__)
            _publish({"stage": "target_listener_reconnecting"})
        finally:
            if connection is not None:
                try:
                    await connection.remove_listener(TARGET_CHANNEL, on_notification)
                    await connection.close()
                except Exception:
                    pass
        await asyncio.sleep(RETRY_DELAY_S)


async def start() -> None:
    if _tasks:
        return
    _tasks.append(asyncio.create_task(_consume_inventory_topics()))
    _tasks.append(asyncio.create_task(_listen_for_target_applies()))


async def stop() -> None:
    for task in _tasks:
        task.cancel()
    await asyncio.gather(*_tasks, return_exceptions=True)
    _tasks.clear()


async def _event_stream(request: Request) -> AsyncIterator[str]:
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
    _subscribers.add(queue)
    try:
        yield "retry: 2000\n\n"
        yield f"event: ready\ndata: {json.dumps({'stage': 'sse_connected'})}\n\n"
        while not await request.is_disconnected():
            try:
                event = await asyncio.wait_for(queue.get(), timeout=KEEPALIVE_S)
            except asyncio.TimeoutError:
                yield ": keepalive\n\n"
                continue
            yield f"event: inventory\ndata: {json.dumps(event, separators=(',', ':'))}\n\n"
    finally:
        _subscribers.discard(queue)


@router.get("/inventory", summary="Stream live inventory replication events")
async def inventory_event_stream(request: Request) -> StreamingResponse:
    return StreamingResponse(
        _event_stream(request),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
