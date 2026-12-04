"""SPEC-005 end-to-end validation runner for RetailSync.

Drives the real FastAPI backend and observes the real replica database, Kafka topics and serving
API. Every latency is derived from a captured timestamp; anything that could not be captured is
reported as ``not measured``. Nothing here fabricates or estimates a streaming result, and no
latency/timeout envelope is asserted (SPEC-005 section 8: envelopes only after baseline runs).

Timestamps (epoch seconds, written to the evidence file):
  source_commit      application timestamp stored in the committed source transaction
                     (order.completed_at / return.created_at / restock time)
  cdc_record         Kafka record timestamp of the Debezium envelope on retailsync.cdc.*
  flink_output       Kafka record timestamp of the Flink-produced derived record
  replica_visible    first poll at which the replica DB showed the expected state
  serving_visible    first poll at which the serving API showed the expected state
Observed visibility times have a resolution of one poll interval. Source and observer clocks are
the same host in the local stack; a negative interval is reported as ``not measured``.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
NOT_MEASURED = "not measured"
DEFAULT_SOURCE_URL = "postgresql://retail_user:retail_pass@localhost:5432/retail_source"
DEFAULT_TARGET_URL = "postgresql://retail_user:retail_pass@localhost:5434/retail_confluent_target"
CDC_BALANCES_TOPIC = "retailsync.cdc.inventory_balances"
CDC_ORDERS_TOPIC = "retailsync.cdc.sales_orders"
AVAILABILITY_TOPIC = "inventory.availability"
ALERTS_TOPIC = "inventory.low_stock_alerts"
DEBEZIUM_CONNECTOR = "retailsync-debezium-transactions"  # carries inventory_balances and the sales tables
SERVING_AVAILABILITY_CONNECTOR = "retailsync-serving-sink-inventory-availability"


# ── pure helpers (unit-tested offline) ───────────────────────────────────────

def parse_ts(value: str) -> float:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def elapsed_ms(start: float | None, end: float | None) -> float | str:
    if start is None or end is None or end < start:
        return NOT_MEASURED
    return round((end - start) * 1000, 1)


def avro_availability_match(sid: str, pid: str, ver: int) -> Callable[[bytes, bytes], bool]:
    """Matcher for decoded ``inventory.availability`` records: ids in the key, version in the value."""
    return lambda k, v: json_has(k, store_id=sid, product_id=pid) and json_has(v, source_version=ver)


def json_has(raw: bytes | None, **expected: Any) -> bool:
    try:
        doc = json.loads(raw or b"")
    except (ValueError, TypeError):
        return False
    return isinstance(doc, dict) and all(doc.get(k) == v for k, v in expected.items())


def summarize(values: list[Any]) -> dict[str, Any]:
    numbers = [v for v in values if isinstance(v, (int, float))]
    if not numbers:
        return {"samples": 0, "min": NOT_MEASURED, "median": NOT_MEASURED, "max": NOT_MEASURED}
    return {
        "samples": len(numbers), "min": min(numbers),
        "median": round(statistics.median(numbers), 1), "max": max(numbers),
    }


def _label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def pushgateway_payload(report: dict[str, Any]) -> str:
    """Prometheus text exposition of the measured latencies in ``report``.

    Only numeric samples are exported; ``not measured`` values are skipped, never estimated.
    """
    lines = [
        "# HELP retailsync_e2e_latency_seconds Measured pipeline latency from the last e2e_validation run",
        "# TYPE retailsync_e2e_latency_seconds gauge",
    ]
    for scn in report["scenarios"]:
        for step, group in scn["metrics"].items():
            for stage, value in sorted(group.items()):
                if isinstance(value, (int, float)):
                    stage_label = stage.removesuffix("_ms")  # the metric is exported in seconds
                    lines.append(
                        f'retailsync_e2e_latency_seconds{{scenario="{_label_value(scn["name"])}",'
                        f'step="{_label_value(step)}",stage="{_label_value(stage_label)}"}} {value / 1000:.6f}')
    lines += [
        "# HELP retailsync_e2e_last_run_timestamp_seconds Start time of the last e2e_validation run",
        "# TYPE retailsync_e2e_last_run_timestamp_seconds gauge",
        f"retailsync_e2e_last_run_timestamp_seconds {parse_ts(report['started_at']):.3f}",
    ]
    return "\n".join(lines) + "\n"


def push_to_gateway(url: str, report: dict[str, Any], timeout: float = 10) -> None:
    """Replace the ``retailsync_e2e`` group on a Prometheus Pushgateway with this run's metrics."""
    if not url.startswith(("http://", "https://")):
        raise ValueError("pushgateway URL must be http(s)")
    request = urllib.request.Request(
        f"{url.rstrip('/')}/metrics/job/retailsync_e2e", data=pushgateway_payload(report).encode(),
        method="PUT", headers={"Content-Type": "text/plain; version=0.0.4"})
    with urllib.request.urlopen(request, timeout=timeout) as response:  # noqa: S310 - scheme checked above
        if response.status not in (200, 202):
            raise RuntimeError(f"pushgateway returned {response.status}")


def wait_for(
    checks: dict[str, Callable[[], bool]], timeout: float, poll: float
) -> dict[str, float | None]:
    """Poll every check until all pass or the bound expires; record first-seen wall time."""
    seen: dict[str, float | None] = {name: None for name in checks}
    deadline = time.time() + timeout
    while True:
        for name, check in checks.items():
            if seen[name] is None:
                try:
                    if check():
                        seen[name] = time.time()
                except Exception:  # transient: service not ready yet; the bound still applies
                    pass
        if all(v is not None for v in seen.values()) or time.time() >= deadline:
            return seen
        time.sleep(poll)


class ScenarioError(Exception):
    pass


class SkipScenario(Exception):
    pass


def expect(condition: Any, message: str) -> None:
    if not condition:
        raise ScenarioError(message)


@dataclass
class Scenario:
    name: str
    correlation_id: str
    timeout_s: float
    inputs: dict[str, Any] = field(default_factory=dict)
    expected: dict[str, Any] = field(default_factory=dict)
    observed: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, Any] = field(default_factory=dict)
    checks: list[dict[str, Any]] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    skipped: str | None = None

    def check(self, name: str, passed: bool, detail: Any = None) -> bool:
        self.checks.append({"name": name, "passed": bool(passed), "detail": detail})
        return bool(passed)

    @property
    def status(self) -> str:
        if self.skipped:
            return "SKIPPED"
        return "PASSED" if self.checks and all(c["passed"] for c in self.checks) else "FAILED"

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name, "status": self.status, "skipped_reason": self.skipped,
            "correlation_id": self.correlation_id, "timeout_s": self.timeout_s,
            "inputs": self.inputs, "expected": self.expected, "observed": self.observed,
            "metrics": self.metrics, "checks": self.checks, "notes": self.notes,
        }


# ── infrastructure access ─────────────────────────────────────────────────────

def http(method: str, url: str, body: Any = None, headers: dict[str, str] | None = None,
         timeout: float = 20) -> tuple[int, Any]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw, status = response.read(), response.status
    except urllib.error.HTTPError as exc:
        raw, status = exc.read(), exc.code
    try:
        return status, json.loads(raw) if raw else None
    except ValueError:
        return status, raw.decode(errors="replace")


def query(url: str, sql: str, params: tuple = ()) -> list[tuple]:
    import psycopg2
    # Neon computes scale to zero; the first connection after idle can take several seconds.
    conn = psycopg2.connect(url.replace("postgresql+asyncpg://", "postgresql://"), connect_timeout=20)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall() if cur.description else []
    finally:
        conn.close()


_AVRO_DESERIALIZERS: dict[str, Any] = {}


def avro_decode(raw: bytes | None, topic: str, field: str) -> bytes:
    """JSON bytes for a Confluent-Avro record (magic byte 0x00 + schema id), via Schema Registry.

    Flink writes ``inventory.availability`` and ``inventory.low_stock_alerts`` as Avro with the
    store/product ids in the *key*. Anything that is not Avro, or cannot be decoded (missing
    ``authlib``/``fastavro``, registry unreachable), is returned unchanged so callers fall back to
    "not measured" instead of guessing."""
    if not raw or raw[:1] != b"\x00":
        return raw or b""
    try:
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroDeserializer
        from confluent_kafka.serialization import MessageField, SerializationContext
        if "client" not in _AVRO_DESERIALIZERS:
            conf = {"url": os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")}
            if os.getenv("SCHEMA_REGISTRY_API_KEY"):
                conf["basic.auth.user.info"] = (
                    f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:{os.getenv('SCHEMA_REGISTRY_API_SECRET', '')}")
            _AVRO_DESERIALIZERS["client"] = AvroDeserializer(SchemaRegistryClient(conf))
        context = SerializationContext(topic, MessageField.KEY if field == "key" else MessageField.VALUE)
        return json.dumps(_AVRO_DESERIALIZERS["client"](raw, context), default=str).encode()
    except Exception:  # noqa: BLE001 - any decode problem means "cannot match", never a crash
        return raw


def kafka_auth() -> dict[str, str]:
    """SASL settings for Confluent Cloud, taken from the same env vars as the backend/.env.
    Empty (plaintext) when KAFKA_SECURITY_PROTOCOL is unset, which keeps the local profile working."""
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "")
    if not protocol:
        return {}
    return {
        "security.protocol": protocol,
        "sasl.mechanism": os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
        "sasl.username": os.getenv("KAFKA_SASL_USERNAME", ""),
        "sasl.password": os.getenv("KAFKA_SASL_PASSWORD", ""),
    }


def kafka_find(bootstrap: str, topic: str, match: Callable[[bytes, bytes], bool],
               after_s: float = 0.0, wait: float = 15.0,
               avro: bool = False) -> tuple[bytes, bytes, float] | None:
    """First record on ``topic`` with timestamp >= after_s whose (key, value) matches.

    With ``avro=True`` the matcher receives JSON-decoded key/value; the raw bytes are returned."""
    try:
        from confluent_kafka import OFFSET_END, Consumer, TopicPartition
    except ImportError:
        return None
    consumer = Consumer({
        "bootstrap.servers": bootstrap, "group.id": f"retailsync-e2e-{uuid.uuid4()}",
        "enable.auto.commit": False, "auto.offset.reset": "earliest", **kafka_auth(),
    })
    try:
        meta = consumer.list_topics(topic, timeout=10)
        if topic not in meta.topics or meta.topics[topic].error:
            return None
        start = [TopicPartition(topic, p, int(after_s * 1000)) for p in meta.topics[topic].partitions]
        resolved = consumer.offsets_for_times(start, timeout=10)
        consumer.assign([tp if tp.offset >= 0 else TopicPartition(tp.topic, tp.partition, OFFSET_END)
                         for tp in resolved])
        deadline = time.time() + wait
        while time.time() < deadline:
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            if msg.timestamp()[1] < after_s * 1000:
                continue
            key, value = msg.key() or b"", msg.value() or b""
            seen_key, seen_value = (avro_decode(key, topic, "key"), avro_decode(value, topic, "value")) if avro \
                else (key, value)
            if match(seen_key, seen_value):
                return msg.key(), msg.value(), msg.timestamp()[1] / 1000
        return None
    except Exception:
        return None
    finally:
        consumer.close()


def kafka_republish(bootstrap: str, topic: str, key: bytes, value: bytes, copies: int) -> None:
    from confluent_kafka import Producer
    producer = Producer({"bootstrap.servers": bootstrap, **kafka_auth()})
    for _ in range(copies):
        producer.produce(topic, key=key, value=value)
    if producer.flush(15):
        raise ScenarioError("duplicate records were not fully delivered to Kafka")


@dataclass
class Config:
    root_url: str = "http://localhost:8000"
    source_url: str = DEFAULT_SOURCE_URL
    target_url: str = DEFAULT_TARGET_URL
    connect_url: str = "http://localhost:8083"
    kafka_bootstrap: str = "localhost:9092"
    timeout: float = 120.0
    poll: float = 0.25
    store_code: str = "HCM-01"

    @property
    def api(self) -> str:
        return f"{self.root_url.rstrip('/')}/api"


def config_from_env(timeout: float, poll: float) -> Config:
    return Config(
        root_url=os.getenv("RETAILSYNC_API_URL", "http://localhost:8000"),
        source_url=os.getenv("RETAILSYNC_E2E_SOURCE_DB_URL", DEFAULT_SOURCE_URL),
        target_url=os.getenv("RETAILSYNC_E2E_TARGET_DB_URL", DEFAULT_TARGET_URL),
        connect_url=os.getenv("CONNECT_URL", "http://localhost:8083"),
        kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"),
        timeout=timeout, poll=poll,
    )


# ── scenario context ──────────────────────────────────────────────────────────

class Ctx:
    def __init__(self, cfg: Config, run_id: str) -> None:
        self.cfg, self.run_id = cfg, run_id
        self.kafka_available = True

    # naming / HTTP
    def corr(self, name: str) -> str:
        return f"{self.run_id}:{name}"

    def key(self, scenario: str, step: str) -> str:
        return f"{self.run_id}:{scenario}:{step}"

    def get(self, path: str) -> tuple[int, Any]:
        return http("GET", self.cfg.api + path)

    def post(self, path: str, body: Any = None, key: str | None = None) -> tuple[int, Any]:
        headers = {"Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        return http("POST", self.cfg.api + path, body, headers)

    # fixtures (deterministic seed data)
    def store(self) -> dict:
        status, rows = self.get("/stores")
        expect(status == 200, f"GET /stores -> {status}")
        match = [r for r in rows if r["code"] == self.cfg.store_code]
        expect(match, f"seed store {self.cfg.store_code} not found; run db/seeds/seed.py")
        return match[0]

    def product(self, sku: str) -> dict:
        status, rows = self.get(f"/products?q={sku}&limit=5")
        expect(status == 200, f"GET /products -> {status}")
        match = [r for r in rows if r["sku"] == sku]
        expect(match, f"seed product {sku} not found; run db/seeds/seed.py")
        return match[0]

    def customer(self, number: int) -> dict:
        email = f"customer{number:03d}@retailsync.local"
        status, rows = self.get(f"/customers?q={email}&limit=5")
        expect(status == 200, f"GET /customers -> {status}")
        match = [r for r in rows if r["email"] == email]
        expect(match, f"seed customer {email} not found; run db/seeds/seed.py")
        return match[0]

    # state readers
    def balance(self, sid: str, pid: str) -> dict:
        status, rows = self.get(f"/inventory?store_id={sid}&product_id={pid}")
        expect(status == 200 and rows, f"no source balance for {sid}/{pid} ({status})")
        return rows[0]

    def source_balance_db(self, sid: str, pid: str) -> tuple | None:
        rows = query(self.cfg.source_url, "select quantity, version from inventory_balances "
                     "where store_id=%s and product_id=%s", (sid, pid))
        return tuple(rows[0]) if rows else None

    def replica_balance(self, sid: str, pid: str) -> tuple | None:
        rows = query(self.cfg.target_url, "select quantity, version from inventory_balances "
                     "where store_id=%s and product_id=%s", (sid, pid))
        return tuple(rows[0]) if rows else None

    def availability(self, sid: str) -> dict[str, dict]:
        status, rows = self.get(f"/inventory/availability?store_id={sid}")
        expect(status == 200, f"GET /inventory/availability -> {status}")
        return {r["product_id"]: r for r in rows}

    def alerts(self, sid: str, pid: str) -> list[dict]:
        status, rows = self.get(f"/inventory/alerts?store_id={sid}&product_id={pid}&limit=200")
        expect(status == 200, f"GET /inventory/alerts -> {status}")
        return rows

    def serving_ok(self, sid: str, pid: str, qty: int, ver: int, status: str | None) -> bool:
        row = self.availability(sid).get(pid)
        return bool(row and row["source_version"] == ver and row["quantity"] == qty
                    and (status is None or row["status"] == status))

    # business operations
    def sell(self, scn: Scenario, store: dict, product: dict, qty: int,
             customer: dict | None = None, step: str = "sale",
             deliver: bool = False) -> tuple[dict, dict, float]:
        """Create and complete an order. ``complete`` is the stock-changing commit and leaves the
        order SHIPPING; the commit timestamp is the inventory row's ``updated_at`` written by that
        transaction. ``deliver=True`` also marks it received, which returns need but stock does not."""
        body: dict[str, Any] = {
            "store_id": store["store_id"],
            "items": [{"product_id": product["product_id"], "quantity": qty}],
        }
        if customer:
            body["customer_id"] = customer["customer_id"]
        status, order = self.post("/orders", body, self.key(scn.name, f"{step}-create"))
        expect(status == 201, f"create order -> {status} {order}")
        status, done = self.post(f"/orders/{order['order_id']}/complete", key=self.key(scn.name, f"{step}-complete"))
        expect(status == 200 and done["status"] == "SHIPPING", f"complete order -> {status} {done}")
        commit_ts = parse_ts(self.balance(store["store_id"], product["product_id"])["updated_at"])
        if deliver:
            status, done = self.post(f"/orders/{order['order_id']}/receive", key=self.key(scn.name, f"{step}-receive"))
            expect(status == 200 and done["status"] == "DELIVERED", f"receive order -> {status} {done}")
        return order, done, commit_ts

    def restock(self, scn: Scenario, store: dict, product: dict, qty: int, step: str = "restock") -> float:
        """Add stock to a store the way the business does: supplier -> DC, then DC -> store transfer."""
        started = time.time()
        status, nodes = self.get("/stores?node_type=DC")
        expect(status == 200 and nodes, f"no distribution center found ({status})")
        dc = nodes[0]
        status, body = self.post("/inventory/restocks", {
            "store_id": dc["store_id"], "product_id": product["product_id"], "quantity": qty,
        }, self.key(scn.name, f"{step}-dc"))
        expect(status == 201, f"dc restock -> {status} {body}")
        status, transfer = self.post("/transfers", {
            "from_node_id": dc["store_id"], "to_node_id": store["store_id"],
            "product_id": product["product_id"], "quantity": qty,
        }, self.key(scn.name, f"{step}-transfer"))
        expect(status == 201, f"transfer -> {status} {transfer}")
        for action in ("ship", "receive"):
            status, body = self.post(f"/transfers/{transfer['transfer_id']}/{action}",
                                     key=self.key(scn.name, f"{step}-{action}"))
            expect(status == 200, f"transfer {action} -> {status} {body}")
        return started

    # eventual-state evidence
    def kafka_ts(self, scn: Scenario, label: str, topic: str, match: Callable[[bytes, bytes], bool],
                 after_s: float, avro: bool = False) -> float | None:
        found = kafka_find(self.cfg.kafka_bootstrap, topic, match, after_s, avro=avro)
        if found is None:
            note = f"{label}: no matching record observed on {topic} (or confluent-kafka unavailable)"
            if note not in scn.notes:
                scn.notes.append(note)
            return None
        return found[2]

    def await_inventory(self, scn: Scenario, label: str, sid: str, pid: str, qty: int, ver: int,
                        commit_ts: float, status: str | None = None) -> dict[str, Any]:
        seen = wait_for({
            "replica": lambda: self.replica_balance(sid, pid) == (qty, ver),
            "serving": lambda: self.serving_ok(sid, pid, qty, ver, status),
        }, scn.timeout_s, self.cfg.poll)
        scn.check(f"{label}.replica_converged", seen["replica"] is not None,
                  {"expected": {"quantity": qty, "version": ver}, "actual": self.replica_balance(sid, pid)})
        scn.check(f"{label}.serving_visible", seen["serving"] is not None,
                  {"expected": {"quantity": qty, "source_version": ver, "status": status}})
        cdc_ts = self.kafka_ts(scn, label, CDC_BALANCES_TOPIC,
                               lambda k, v: sid.encode() in k and pid.encode() in k, commit_ts)
        flink_ts = self.kafka_ts(scn, label, AVAILABILITY_TOPIC, avro_availability_match(sid, pid, ver),
                                 commit_ts, avro=True)
        scn.observed[label] = {
            "source_commit": commit_ts, "cdc_record": cdc_ts, "replica_visible": seen["replica"],
            "flink_output": flink_ts, "serving_visible": seen["serving"],
        }
        scn.metrics[label] = {
            "cdc_latency_ms": elapsed_ms(commit_ts, cdc_ts),
            "replica_convergence_ms": elapsed_ms(commit_ts, seen["replica"]),
            "flink_latency_ms": elapsed_ms(cdc_ts, flink_ts),
            "end_to_end_visibility_ms": elapsed_ms(commit_ts, seen["serving"]),
        }
        return scn.observed[label]





    def serving_consistency(self, sid: str) -> dict[str, int]:
        source = {str(r[0]): (r[1], r[2]) for r in query(
            self.cfg.source_url, "select product_id, quantity, version from inventory_balances where store_id=%s", (sid,))}
        counts = {"rows": 0, "matching": 0, "stale": 0, "mismatched": 0}
        for pid, row in self.availability(sid).items():
            counts["rows"] += 1
            src = source.get(pid)
            if src is None or row["source_version"] > src[1]:
                counts["mismatched"] += 1
            elif row["source_version"] < src[1]:
                counts["stale"] += 1
            elif row["quantity"] == src[0]:
                counts["matching"] += 1
            else:
                counts["mismatched"] += 1
        return counts

    def preflight(self) -> list[str]:
        problems: list[str] = []
        try:
            status, _ = http("GET", f"{self.cfg.root_url.rstrip('/')}/health", timeout=5)
            if status != 200:
                problems.append(f"API health returned {status}")
        except Exception as exc:
            problems.append(f"API unreachable at {self.cfg.root_url}: {type(exc).__name__}")
        for label, url in (("source", self.cfg.source_url), ("replica/serving", self.cfg.target_url)):
            try:
                query(url, "select 1")
            except Exception as exc:
                problems.append(f"{label} database unreachable: {type(exc).__name__}")
        if not problems:
            try:
                self.store(), self.product("RS-0001"), self.customer(1)
                status, _ = self.get(f"/inventory/availability?store_id={self.store()['store_id']}")
                if status != 200:
                    problems.append(f"serving API returned {status}; set SERVING_DB_URL on the backend")
            except Exception as exc:
                problems.append(str(exc))
        return problems


# ── the four required end-to-end scenarios ───────────────────────────────────

def scenario_completed_sale(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0001")
    sid, pid = store["store_id"], product["product_id"]
    before = ctx.balance(sid, pid)
    qty, ver = before["quantity"] - 1, before["version"] + 1
    expectation = {"quantity": qty, "version": ver}
    scn.inputs = {"store": store["code"], "sku": product["sku"], "sale_quantity": 1, "before": {
        "quantity": before["quantity"], "version": before["version"]}}
    scn.expected = {"source": expectation, "replica": expectation, "serving": {**expectation, "source_version": ver}}

    order, done, commit_ts = ctx.sell(scn, store, product, 1)
    scn.inputs["order_id"] = order["order_id"]
    after = ctx.balance(sid, pid)
    scn.check("source.api_balance", (after["quantity"], after["version"]) == (qty, ver), after)
    scn.check("source.db_balance", ctx.source_balance_db(sid, pid) == (qty, ver))
    status, replay = ctx.post(f"/orders/{order['order_id']}/complete", key=ctx.key(scn.name, "sale-complete"))
    scn.check("api.complete_replay_is_idempotent", status == 200 and replay.get("replayed") is True
              and ctx.balance(sid, pid)["quantity"] == qty, {"status": status})
    ctx.await_inventory(scn, "sale", sid, pid, qty, ver, commit_ts, "IN_STOCK")
    replica_order = query(ctx.cfg.target_url, "select status from sales_orders where order_id=%s", (order["order_id"],))
    scn.check("replica.order_shipping", replica_order == [("SHIPPING",)], replica_order)


def scenario_low_stock_transition(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0002")
    sid, pid, threshold = store["store_id"], product["product_id"], product["low_stock_threshold"]
    scn.inputs = {"store": store["code"], "sku": product["sku"], "low_stock_threshold": threshold}
    bal = ctx.balance(sid, pid)
    arrange_ts = None
    if bal["quantity"] <= threshold:
        arrange_ts = ctx.restock(scn, store, product, threshold + 1 - bal["quantity"], "arrange-restock")
    elif bal["quantity"] > threshold + 1:
        _, _, arrange_ts = ctx.sell(scn, store, product, bal["quantity"] - threshold - 1, step="arrange-sale")
    arranged = ctx.balance(sid, pid)
    expect(arranged["quantity"] == threshold + 1, f"arrangement failed: {arranged['quantity']}")
    ctx.await_inventory(scn, "arrange", sid, pid, arranged["quantity"], arranged["version"],
                        arrange_ts or time.time(), "IN_STOCK")
    qty, ver = threshold, arranged["version"] + 1
    # The alert is the current low-stock state of the pair, so its id has no version.
    scn.expected = {"source": {"quantity": qty, "version": ver}, "serving_status": "LOW_STOCK",
                    "alert_id": f"{sid}:{pid}"}
    _, _, commit_ts = ctx.sell(scn, store, product, 1, step="cross-threshold")
    scn.check("source.db_balance", ctx.source_balance_db(sid, pid) == (qty, ver))
    ctx.await_inventory(scn, "transition", sid, pid, qty, ver, commit_ts, "LOW_STOCK")
    alert_id = f"{sid}:{pid}"
    seen = wait_for({"alert": lambda: any(a["alert_id"] == alert_id and a["new_status"] == "LOW_STOCK"
                                          and a["quantity"] == qty for a in ctx.alerts(sid, pid))},
                    scn.timeout_s, ctx.cfg.poll)
    scn.check("serving.alert_visible", seen["alert"] is not None, {"alert_id": alert_id})
    alert_ts = ctx.kafka_ts(scn, "alert", ALERTS_TOPIC,
                            lambda k, v: json_has(v, store_id=sid, product_id=pid, new_status="LOW_STOCK"),
                            commit_ts, avro=True)
    scn.observed["alert"] = {"flink_output": alert_ts, "serving_visible": seen["alert"]}
    scn.metrics["alert"] = {"end_to_end_visibility_ms": elapsed_ms(commit_ts, seen["alert"]),
                            "commit_to_flink_output_ms": elapsed_ms(commit_ts, alert_ts)}



def scenario_partial_return(ctx: Ctx, scn: Scenario) -> None:
    store, product, customer = ctx.store(), ctx.product("RS-0005"), ctx.customer(2)
    sid, pid = store["store_id"], product["product_id"]
    before = ctx.balance(sid, pid)
    price, sold, returned = int(float(product["unit_price_vnd"])), 3, 1
    after_sale = (before["quantity"] - sold, before["version"] + 1)
    after_return = (after_sale[0] + returned, after_sale[1] + 1)
    scn.inputs = {"store": store["code"], "sku": product["sku"], "customer": customer["email"],
                  "sold": sold, "returned": returned}
    scn.expected = {"after_sale": {"quantity": after_sale[0], "version": after_sale[1]},
                    "after_return": {"quantity": after_return[0], "version": after_return[1]},
                    "over_return": {"status": 422, "code": "RETURN_EXCEEDS_PURCHASED"}}
    order, done, sale_ts = ctx.sell(scn, store, product, sold, customer, deliver=True)
    scn.inputs["order_id"] = order["order_id"]
    ctx.await_inventory(scn, "sale", sid, pid, *after_sale, sale_ts, "IN_STOCK")

    item = done["items"][0]
    status, over = ctx.post(f"/orders/{order['order_id']}/returns", {"items": [{
        "order_item_id": item["order_item_id"], "quantity": sold + 1, "restockable": True}]},
        ctx.key(scn.name, "return-too-many"))
    scn.check("api.over_return_rejected", status == 422 and over.get("code") == "RETURN_EXCEEDS_PURCHASED", over)
    scn.check("source.over_return_changed_nothing", ctx.source_balance_db(sid, pid) == after_sale)

    status, ret = ctx.post(f"/orders/{order['order_id']}/returns", {"items": [{
        "order_item_id": item["order_item_id"], "quantity": returned, "restockable": True}]},
        ctx.key(scn.name, "return"))
    expect(status == 201, f"create return -> {status} {ret}")
    return_ts = parse_ts(ret["created_at"])
    scn.inputs["return_id"] = ret["return_id"]
    scn.check("source.refund_total", int(float(ret["refund_total_vnd"])) == price * returned, ret["refund_total_vnd"])
    scn.check("source.db_balance_after_return", ctx.source_balance_db(sid, pid) == after_return)
    status, refreshed = ctx.get(f"/orders/{order['order_id']}")
    scn.check("api.order_shows_return", status == 200 and refreshed["items"][0]["returned_quantity"] == returned)
    ctx.await_inventory(scn, "return", sid, pid, *after_return, return_ts, "IN_STOCK")
    # sales_return_items has its own topic and sink, so it can land after the inventory row.
    def return_items_replicated() -> bool:
        rows = query(ctx.cfg.target_url, "select count(*) from sales_return_items where return_id=%s", (ret["return_id"],))
        return rows == [(1,)]

    seen = wait_for({"return_items": return_items_replicated}, scn.timeout_s, ctx.cfg.poll)
    scn.check("replica.return_items", seen["return_items"] is not None, {"return_id": ret["return_id"]})


# ── additional resilience scenarios ──────────────────────────────────────────

def scenario_concurrent_sale(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0007")
    sid, pid = store["store_id"], product["product_id"]
    bal = ctx.balance(sid, pid)
    qty = bal["quantity"]
    scn.inputs = {"store": store["code"], "sku": product["sku"], "orders": 2, "quantity_each": qty}
    scn.expected = {"completed": 1, "rejected": 1, "rejection_code": "INSUFFICIENT_STOCK", "final_quantity": 0}
    order_ids = []
    for n in range(2):
        status, order = ctx.post("/orders", {"store_id": sid, "items": [{"product_id": pid, "quantity": qty}]},
                                 ctx.key(scn.name, f"create-{n}"))
        expect(status == 201, f"create order -> {status} {order}")
        order_ids.append(order["order_id"])
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda item: ctx.post(f"/orders/{item[1]}/complete", key=ctx.key(scn.name, f"complete-{item[0]}")),
                                enumerate(order_ids)))
    codes = sorted(r[0] for r in results)
    scn.check("api.exactly_one_sale_succeeds", codes == [200, 422], codes)
    rejected = next((r[1] for r in results if r[0] == 422), {})
    scn.check("api.rejection_code", rejected.get("code") == "INSUFFICIENT_STOCK", rejected)
    ok = next((r[1] for r in results if r[0] == 200), None)
    final = ctx.source_balance_db(sid, pid)
    scn.check("source.no_oversell", final is not None and final[0] == 0 and final[1] == bal["version"] + 1, final)
    if ok and final:
        commit_ts = parse_ts(ctx.balance(sid, pid)["updated_at"])
        ctx.await_inventory(scn, "concurrent", sid, pid, 0, final[1], commit_ts, "OUT_OF_STOCK")
    ctx.restock(scn, store, product, qty, "restore-stock")
    scn.notes.append("stock restored to its pre-scenario quantity with a restock movement")


def scenario_duplicate_events(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0006")
    sid, pid = store["store_id"], product["product_id"]
    _, _, ts = ctx.sell(scn, store, product, 1, step="seed-sale")
    bal = ctx.balance(sid, pid)
    ctx.await_inventory(scn, "seed", sid, pid, bal["quantity"], bal["version"], ts)
    found = kafka_find(ctx.cfg.kafka_bootstrap, AVAILABILITY_TOPIC,
                       avro_availability_match(sid, pid, bal["version"]), avro=True)
    if found is None:
        raise SkipScenario("current availability record not readable from Kafka (confluent-kafka missing or topic empty)")
    row_before = ctx.availability(sid)[pid]
    scn.inputs = {"topic": AVAILABILITY_TOPIC, "duplicate_copies": 2, "source_version": bal["version"]}
    scn.expected = {"serving_row_unchanged": True, "rows_for_key": 1}
    kafka_republish(ctx.cfg.kafka_bootstrap, AVAILABILITY_TOPIC, found[0], found[1], copies=2)
    # Single-partition topic: once a later real event is served, the duplicates were already applied.
    sentinel_product = ctx.product("RS-0008")
    _, _, sentinel_ts = ctx.sell(scn, store, sentinel_product, 1, step="sentinel-sale")
    s_bal = ctx.balance(sid, sentinel_product["product_id"])
    ctx.await_inventory(scn, "sentinel", sid, sentinel_product["product_id"], s_bal["quantity"], s_bal["version"], sentinel_ts)
    row_after = ctx.availability(sid)[pid]
    scn.check("serving.row_unchanged_by_duplicates", row_after == row_before, {"before": row_before, "after": row_after})
    count = query(ctx.cfg.target_url, "select count(*) from inventory_availability where store_id=%s and product_id=%s", (sid, pid))
    scn.check("serving.single_row_for_key", count == [(1,)], count)


def scenario_throughput_burst(ctx: Ctx, scn: Scenario, burst: int) -> None:
    if burst <= 0:
        raise SkipScenario("no burst requested; throughput is reported as not measured")
    store = ctx.store()
    sid = store["store_id"]
    skus = [f"RS-{n:04d}" for n in range(100, 100 + min(burst, 100))]
    scn.inputs = {"store": store["code"], "sales": len(skus), "skus": [skus[0], skus[-1]]}
    targets: dict[str, tuple[int, int]] = {}
    started = time.time()
    last_commit = started
    for sku in skus:
        product = ctx.product(sku)
        _, done, commit_ts = ctx.sell(scn, store, product, 1, step=f"burst-{sku}")
        bal = ctx.balance(sid, product["product_id"])
        targets[product["product_id"]] = (bal["quantity"], bal["version"])
        last_commit = commit_ts
    commit_window = time.time() - started
    scn.expected = {"serving_rows_converged": len(targets)}

    def all_visible() -> bool:
        rows = ctx.availability(sid)
        return all(pid in rows and rows[pid]["source_version"] == v and rows[pid]["quantity"] == q
                   for pid, (q, v) in targets.items())

    seen = wait_for({"serving": all_visible}, scn.timeout_s, ctx.cfg.poll)
    scn.check("serving.all_sales_visible", seen["serving"] is not None, {"sales": len(targets)})
    replica_ok = all(ctx.replica_balance(sid, pid) == qv for pid, qv in targets.items())
    scn.check("replica.all_sales_converged", replica_ok)
    scn.observed["burst"] = {"first_request": started, "last_commit": last_commit, "all_serving_visible": seen["serving"]}
    scn.metrics["burst"] = {
        "sales": len(targets),
        "api_commit_throughput_per_s": round(len(targets) / commit_window, 2) if commit_window > 0 else NOT_MEASURED,
        "last_commit_to_all_visible_ms": elapsed_ms(last_commit, seen["serving"]),
        "serving_drain_throughput_per_s": (round(len(targets) / (seen["serving"] - started), 2)
                                           if seen["serving"] and seen["serving"] > started else NOT_MEASURED),
    }


def scenario_connector_restart(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0009")
    sid, pid = store["store_id"], product["product_id"]
    names = [DEBEZIUM_CONNECTOR, SERVING_AVAILABILITY_CONNECTOR]
    scn.inputs = {"restarted_connectors": names}
    for name in names:
        status, _ = http("POST", f"{ctx.cfg.connect_url}/connectors/{name}/restart?includeTasks=true&onlyFailed=false")
        scn.check(f"connect.restart_accepted.{name}", status in (200, 202, 204), status)
    before = ctx.balance(sid, pid)
    _, _, commit_ts = ctx.sell(scn, store, product, 1, step="after-restart")
    qty, ver = before["quantity"] - 1, before["version"] + 1
    scn.expected = {"quantity": qty, "version": ver, "replica_rows": 1, "availability_rows": 1}
    ctx.await_inventory(scn, "post_restart", sid, pid, qty, ver, commit_ts, None)
    for table, sql in (("inventory_balances", "select count(*) from inventory_balances where store_id=%s and product_id=%s"),
                       ("inventory_availability", "select count(*) from inventory_availability where store_id=%s and product_id=%s")):
        rows = query(ctx.cfg.target_url, sql, (sid, pid))
        scn.check(f"replica.single_row.{table}", rows == [(1,)], rows)
    for name in names:
        status, body = http("GET", f"{ctx.cfg.connect_url}/connectors/{name}/status")
        states = [body["connector"]["state"]] + [t["state"] for t in body.get("tasks", [])] if status == 200 else []
        scn.check(f"connect.running.{name}", bool(states) and all(s == "RUNNING" for s in states), states)


def scenario_flink_recovery(ctx: Ctx, scn: Scenario) -> None:
    store, product = ctx.store(), ctx.product("RS-0010")
    sid, pid = store["store_id"], product["product_id"]
    scn.inputs = {"action": "confluent/scripts/flink_lifecycle.sh restart (cancel + redeploy jobs)"}
    scn.notes.append("Flink SQL jobs have no automatic restart strategy here; recovery means redeploying from the Kafka log.")
    result = subprocess.run(["bash", "confluent/scripts/flink_lifecycle.sh", "restart"], cwd=ROOT,
                            capture_output=True, text=True, timeout=600)
    scn.check("flink.restart_command", result.returncode == 0, {"returncode": result.returncode})
    before = ctx.balance(sid, pid)
    _, _, commit_ts = ctx.sell(scn, store, product, 1, step="after-flink-restart")
    qty, ver = before["quantity"] - 1, before["version"] + 1
    scn.expected = {"quantity": qty, "version": ver, "serving_mismatched_rows": 0}
    ctx.await_inventory(scn, "post_recovery", sid, pid, qty, ver, commit_ts, None)
    consistency = ctx.serving_consistency(sid)
    scn.observed["serving_consistency"] = consistency
    scn.check("serving.no_mismatched_rows_after_replay", consistency["mismatched"] == 0, consistency)


SCENARIOS: dict[str, Callable[..., None]] = {
    "completed_sale": scenario_completed_sale,
    "low_stock_transition": scenario_low_stock_transition,
    "partial_return": scenario_partial_return,
    "concurrent_sale": scenario_concurrent_sale,
    "duplicate_events": scenario_duplicate_events,
    "throughput_burst": scenario_throughput_burst,
    "connector_restart": scenario_connector_restart,
    "flink_recovery": scenario_flink_recovery,
}
DEFAULT_SCENARIOS = ["completed_sale", "low_stock_transition", "partial_return"]
DISRUPTIVE = {"connector_restart", "flink_recovery"}


def run_scenario(ctx: Ctx, name: str, burst: int = 0) -> Scenario:
    scn = Scenario(name, ctx.corr(name), ctx.cfg.timeout)
    try:
        if name == "throughput_burst":
            scenario_throughput_burst(ctx, scn, burst)
        else:
            SCENARIOS[name](ctx, scn)
    except SkipScenario as exc:
        scn.skipped = str(exc)
    except Exception as exc:
        scn.check("unexpected_error", False, f"{type(exc).__name__}: {exc}")
    return scn


def build_report(run_id: str, cfg: Config, results: list[Scenario], started: float) -> dict[str, Any]:
    metric_values: dict[str, list[Any]] = {}
    for scn in results:
        for label, group in scn.metrics.items():
            for metric, value in group.items():
                metric_values.setdefault(metric, []).append(value)
    checks = [c for scn in results for c in scn.checks]
    return {
        "run_id": run_id,
        "started_at": datetime.fromtimestamp(started, timezone.utc).isoformat(),
        "poll_interval_s": cfg.poll,
        "timeout_bound_s": cfg.timeout,
        "timeout_note": "Safety bound for polling only; not a performance claim or acceptance envelope.",
        "clock_note": "Source timestamps come from the backend; observer timestamps from this host. "
                      "Negative intervals are reported as 'not measured'.",
        "scenarios": [scn.to_dict() for scn in results],
        "metric_summary": {name: summarize(vals) for name, vals in sorted(metric_values.items())},
        "correctness": {
            "scenarios_passed": sum(s.status == "PASSED" for s in results),
            "scenarios_failed": sum(s.status == "FAILED" for s in results),
            "scenarios_skipped": sum(s.status == "SKIPPED" for s in results),
            "checks_passed": sum(c["passed"] for c in checks),
            "checks_failed": sum(not c["passed"] for c in checks),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--scenarios", default=",".join(DEFAULT_SCENARIOS),
                        help=f"comma list or 'all'; available: {', '.join(SCENARIOS)}")
    parser.add_argument("--burst", type=int, default=0, help="sales for throughput_burst (max 100)")
    parser.add_argument("--timeout", type=float, default=120.0, help="polling bound per wait, seconds")
    parser.add_argument("--poll", type=float, default=0.25, help="poll interval, seconds")
    parser.add_argument("--allow-disruptive", action="store_true",
                        help="permit connector_restart / flink_recovery (restarts only RetailSync components)")
    parser.add_argument("--evidence-dir", default=str(ROOT / "evidence"))
    parser.add_argument("--pushgateway-url", default=os.getenv("RETAILSYNC_PUSHGATEWAY_URL", ""),
                        help="push measured latencies to this Prometheus Pushgateway (e.g. http://127.0.0.1:9091)")
    parser.add_argument("--preflight-only", action="store_true")
    args = parser.parse_args(argv)

    names = list(SCENARIOS) if args.scenarios == "all" else [n.strip() for n in args.scenarios.split(",") if n.strip()]
    unknown = [n for n in names if n not in SCENARIOS]
    if unknown:
        parser.error(f"unknown scenarios: {', '.join(unknown)}")
    if DISRUPTIVE & set(names) and not args.allow_disruptive:
        parser.error("connector_restart/flink_recovery require --allow-disruptive")

    started = time.time()
    run_id = f"e2e-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"
    cfg = config_from_env(args.timeout, args.poll)
    ctx = Ctx(cfg, run_id)
    problems = ctx.preflight()
    if problems:
        print("Preflight failed; no scenario was run:", file=sys.stderr)
        for problem in problems:
            print(f"  - {problem}", file=sys.stderr)
        return 2
    print(f"Preflight OK. Run {run_id}")
    if args.preflight_only:
        return 0

    results: list[Scenario] = []
    for name in names:
        scn = run_scenario(ctx, name, args.burst)
        results.append(scn)
        print(f"[{scn.status:7}] {name}")
        for check in scn.checks:
            if not check["passed"]:
                print(f"    FAILED {check['name']}: {check['detail']}")
        if scn.skipped:
            print(f"    skipped: {scn.skipped}")

    report = build_report(run_id, cfg, results, started)
    out_dir = Path(args.evidence_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"{run_id}.json"
    out_file.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print("\nMetric summary (ms unless stated; 'not measured' when no timestamp was captured):")
    for metric, stats in report["metric_summary"].items():
        print(f"  {metric:36} samples={stats['samples']} min={stats['min']} median={stats['median']} max={stats['max']}")
    print(f"Correctness: {report['correctness']}")
    print(f"Evidence written to {out_file}")
    if args.pushgateway_url:
        try:
            push_to_gateway(args.pushgateway_url, report)
            print(f"Latencies pushed to {args.pushgateway_url}")
        except (OSError, ValueError, RuntimeError) as exc:
            print(f"Pushgateway export failed: {type(exc).__name__}", file=sys.stderr)
    return 1 if report["correctness"]["scenarios_failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
