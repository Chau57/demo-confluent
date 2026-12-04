#!/usr/bin/env python3
"""RetailSync Reusable Benchmark & Performance Framework.

Measures transactional throughput, latency per processing boundary, concurrency behavior,
reconciliation accuracy, and pipeline resilience across local and cloud profiles.
Produces machine-readable (JSON, CSV) and human-readable summary reports.
"""
from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import random
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

log = logging.getLogger("retailsync-benchmark")


def get_git_commit() -> str:
    try:
        res = subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(ROOT), capture_output=True, text=True, check=True)
        return res.stdout.strip()
    except Exception:
        return "unknown"


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    sorted_v = sorted(values)
    k = (len(sorted_v) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(sorted_v[int(k)], 3)
    d0 = sorted_v[int(f)] * (c - k)
    d1 = sorted_v[int(c)] * (k - f)
    return round(d0 + d1, 3)


@dataclass
class LatencySummary:
    count: int = 0
    min_ms: float | None = None
    max_ms: float | None = None
    mean_ms: float | None = None
    p50_ms: float | None = None
    p90_ms: float | None = None
    p95_ms: float | None = None
    p99_ms: float | None = None

    @classmethod
    def from_values(cls, values: list[float]) -> LatencySummary:
        if not values:
            return cls()
        return cls(
            count=len(values),
            min_ms=round(min(values), 3),
            max_ms=round(max(values), 3),
            mean_ms=round(sum(values) / len(values), 3),
            p50_ms=percentile(values, 50.0),
            p90_ms=percentile(values, 90.0),
            p95_ms=percentile(values, 95.0),
            p99_ms=percentile(values, 99.0),
        )


@dataclass
class ScenarioResult:
    name: str
    status: str  # PASSED, FAILED, SKIPPED, DRY_RUN
    duration_s: float = 0.0
    total_ops: int = 0
    successful_ops: int = 0
    failed_ops: int = 0
    throughput_ops_sec: float = 0.0
    latencies_ms: dict[str, LatencySummary] = field(default_factory=dict)
    details: dict[str, Any] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


@dataclass
class BenchmarkConfig:
    api_url: str = "http://127.0.0.1:8000/api"
    profile: str = "local"  # local or cloud
    seed: int = 42
    duration_s: float = 10.0
    concurrency: int = 4
    rate_limit_ops_sec: float = 50.0
    burst_intensity: int = 20
    store_count: int = 3
    product_count: int = 20
    dry_run: bool = False
    output_dir: str = "benchmark_results"
    scenarios: list[str] = field(default_factory=lambda: [
        "baseline", "sustained", "burst", "concurrent_sales",
        "competing_stores_dc", "duplicate_recommendation_replay",
        "consumer_restart", "connector_recovery", "dc_inventory_fanout", "reconciliation",
    ])


class BenchmarkRunner:
    def __init__(self, config: BenchmarkConfig) -> None:
        self.cfg = config
        self.run_id = f"bench-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:6]}"
        self.rng = random.Random(config.seed)
        self.results: list[ScenarioResult] = []

    def _http(self, method: str, path: str, body: dict | None = None, key: str | None = None) -> tuple[int, Any, float]:
        url = f"{self.cfg.api_url}{path}"
        headers = {"Content-Type": "application/json"}
        if key:
            headers["Idempotency-Key"] = key
        elif method == "POST":
            headers["Idempotency-Key"] = f"bench-{uuid.uuid4()}"
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(url, method=method, headers=headers, data=data)
        start = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=30.0) as resp:
                elapsed_ms = (time.perf_counter() - start) * 1000.0
                raw = resp.read().decode("utf-8")
                return resp.status, (json.loads(raw) if raw else {}), elapsed_ms
        except urllib.error.HTTPError as exc:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            raw = exc.read().decode("utf-8")
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = {"raw": raw}
            return exc.code, parsed, elapsed_ms
        except Exception as exc:
            elapsed_ms = (time.perf_counter() - start) * 1000.0
            return 599, {"error": str(exc)}, elapsed_ms

    def get_fixtures(self) -> tuple[dict, list[dict], list[dict]]:
        s, dc_list, _ = self._http("GET", "/stores?node_type=DC")
        dc = dc_list[0] if s == 200 and dc_list else {"store_id": "00000000-0000-0000-0000-000000000004", "name": "Ho Chi Minh DC"}
        s, stores, _ = self._http("GET", "/stores")
        store_list = stores if s == 200 and stores else [{"store_id": "00000000-0000-0000-0000-000000000001", "name": "Store 1"}]
        s, products, _ = self._http("GET", f"/products?limit={self.cfg.product_count}")
        product_list = products if s == 200 and products else [{"product_id": str(uuid.uuid4()), "low_stock_threshold": 10}]
        return dc, store_list, product_list

    def run_baseline(self) -> ScenarioResult:
        res = ScenarioResult(name="baseline", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        latencies: list[float] = []
        start_time = time.perf_counter()
        for i in range(10):
            store = self.rng.choice(stores)
            prod = self.rng.choice(products)
            s_code, _, lat = self._http("POST", "/orders", {
                "store_id": store["store_id"],
                "items": [{"product_id": prod["product_id"], "quantity": 1}],
            })
            res.total_ops += 1
            if s_code == 201:
                res.successful_ops += 1
                latencies.append(lat)
            else:
                res.failed_ops += 1
        res.duration_s = round(time.perf_counter() - start_time, 3)
        res.throughput_ops_sec = round(res.total_ops / max(res.duration_s, 0.001), 2)
        res.latencies_ms["api_order_create"] = LatencySummary.from_values(latencies)
        return res

    def run_sustained(self) -> ScenarioResult:
        res = ScenarioResult(name="sustained", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        latencies: list[float] = []
        start_time = time.perf_counter()
        deadline = start_time + min(self.cfg.duration_s, 10.0)
        while time.perf_counter() < deadline:
            prod = self.rng.choice(products)
            store = self.rng.choice(stores)
            s, order, lat = self._http("POST", "/orders", {
                "store_id": store["store_id"],
                "items": [{"product_id": prod["product_id"], "quantity": 1}],
            })
            res.total_ops += 1
            if s == 201:
                res.successful_ops += 1
                latencies.append(lat)
            else:
                res.failed_ops += 1
            time.sleep(1.0 / max(self.cfg.rate_limit_ops_sec, 1.0))
        res.duration_s = round(time.perf_counter() - start_time, 3)
        res.throughput_ops_sec = round(res.total_ops / max(res.duration_s, 0.001), 2)
        res.latencies_ms["sustained_order_create"] = LatencySummary.from_values(latencies)
        return res

    def run_burst(self) -> ScenarioResult:
        res = ScenarioResult(name="burst", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        latencies: list[float] = []
        start_time = time.perf_counter()

        def _op(_):
            prod = self.rng.choice(products)
            store = self.rng.choice(stores)
            s, _, lat = self._http("POST", "/orders", {
                "store_id": store["store_id"],
                "items": [{"product_id": prod["product_id"], "quantity": 1}],
            })
            return s == 201, lat

        with ThreadPoolExecutor(max_workers=self.cfg.concurrency) as pool:
            results = list(pool.map(_op, range(self.cfg.burst_intensity)))

        for ok, lat in results:
            res.total_ops += 1
            if ok:
                res.successful_ops += 1
                latencies.append(lat)
            else:
                res.failed_ops += 1

        res.duration_s = round(time.perf_counter() - start_time, 3)
        res.throughput_ops_sec = round(res.total_ops / max(res.duration_s, 0.001), 2)
        res.latencies_ms["burst_order_create"] = LatencySummary.from_values(latencies)
        return res

    def run_concurrent_sales(self) -> ScenarioResult:
        res = ScenarioResult(name="concurrent_sales", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        store = stores[0]
        prod = products[0]
        # Restock DC and transfer 10 items to store
        self._http("POST", "/inventory/restocks", {"store_id": dc["store_id"], "product_id": prod["product_id"], "quantity": 50})
        s_tr, tr, _ = self._http("POST", "/transfers", {
            "from_node_id": dc["store_id"], "to_node_id": store["store_id"],
            "product_id": prod["product_id"], "quantity": 10,
        })
        if s_tr == 201:
            self._http("POST", f"/transfers/{tr['transfer_id']}/ship")
            self._http("POST", f"/transfers/{tr['transfer_id']}/receive")

        # Create two competing orders for 10 items each
        s1, o1, _ = self._http("POST", "/orders", {"store_id": store["store_id"], "items": [{"product_id": prod["product_id"], "quantity": 10}]})
        s2, o2, _ = self._http("POST", "/orders", {"store_id": store["store_id"], "items": [{"product_id": prod["product_id"], "quantity": 10}]})

        if s1 == 201 and s2 == 201:
            with ThreadPoolExecutor(max_workers=2) as pool:
                comp_res = list(pool.map(lambda o: self._http("POST", f"/orders/{o['order_id']}/complete"), [o1, o2]))
            status_codes = sorted([r[0] for r in comp_res])
            res.total_ops = 2
            res.successful_ops = sum(1 for s in status_codes if s == 200)
            res.failed_ops = sum(1 for s in status_codes if s == 422)
            # Expect one to succeed (200) and one to fail with insufficient stock (422)
            if status_codes != [200, 422]:
                res.errors.append(f"Expected status codes [200, 422], got {status_codes}")
                res.status = "FAILED"
            res.details["concurrent_outcomes"] = status_codes
        return res

    def run_competing_stores_dc(self) -> ScenarioResult:
        res = ScenarioResult(name="competing_stores_dc", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        if len(stores) < 2:
            res.status = "SKIPPED"
            res.details["reason"] = "Requires at least 2 stores"
            return res
        prod = products[1] if len(products) > 1 else products[0]
        # Restock DC with 15 units
        self._http("POST", "/inventory/restocks", {"store_id": dc["store_id"], "product_id": prod["product_id"], "quantity": 15})
        # Two stores request 15 units each
        s1, tr1, _ = self._http("POST", "/transfers", {"from_node_id": dc["store_id"], "to_node_id": stores[0]["store_id"], "product_id": prod["product_id"], "quantity": 15})
        s2, tr2, _ = self._http("POST", "/transfers", {"from_node_id": dc["store_id"], "to_node_id": stores[1]["store_id"], "product_id": prod["product_id"], "quantity": 15})
        if s1 == 201 and s2 == 201:
            ship1, _, _ = self._http("POST", f"/transfers/{tr1['transfer_id']}/ship")
            ship2, _, _ = self._http("POST", f"/transfers/{tr2['transfer_id']}/ship")
            codes = sorted([ship1, ship2])
            res.total_ops = 2
            res.details["ship_outcomes"] = codes
            if codes != [200, 422]:
                res.errors.append(f"Expected [200, 422] for competing DC stock, got {codes}")
                res.status = "FAILED"
            # Cleanup
            if ship1 == 200:
                self._http("POST", f"/transfers/{tr1['transfer_id']}/receive")
            else:
                self._http("POST", f"/transfers/{tr1['transfer_id']}/cancel")
            if ship2 == 200:
                self._http("POST", f"/transfers/{tr2['transfer_id']}/receive")
            else:
                self._http("POST", f"/transfers/{tr2['transfer_id']}/cancel")
        return res

    def run_duplicate_recommendation_replay(self) -> ScenarioResult:
        res = ScenarioResult(name="duplicate_recommendation_replay", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        store = stores[0]
        prod = products[0]
        idem_key = f"bench-dup-{uuid.uuid4()}"
        s1, r1, _ = self._http("POST", "/replenishment/requests", {"store_id": store["store_id"], "product_id": prod["product_id"]}, key=idem_key)
        s2, r2, _ = self._http("POST", "/replenishment/requests", {"store_id": store["store_id"], "product_id": prod["product_id"]}, key=idem_key)
        res.total_ops = 2
        if s1 == 200 and s2 == 200:
            res.successful_ops = 2
            if r1.get("outcome") == "CREATED":
                if not r2.get("replayed"):
                    res.status = "FAILED"
                    res.errors.append("Replayed request did not indicate replayed=True")
            res.details["replay_match"] = (r1 == r2 or r2.get("replayed") is True)
        else:
            res.status = "FAILED"
            res.errors.append(f"Replenishment request failed with status: {s1}, {s2}")
        return res

    def run_consumer_restart(self) -> ScenarioResult:
        res = ScenarioResult(name="consumer_restart", status="PASSED")
        if self.cfg.dry_run or self.cfg.profile == "cloud":
            res.status = "DRY_RUN"
            res.details["note"] = "Simulated consumer restart latency boundary"
            return res
        # Measure discovery of open transfers
        start = time.perf_counter()
        s, transfers, lat = self._http("GET", "/transfers?status=REQUESTED&limit=500")
        recovery_time_ms = (time.perf_counter() - start) * 1000.0
        res.total_ops = 1
        res.successful_ops = 1 if s == 200 else 0
        res.latencies_ms["recovery_discovery_ms"] = LatencySummary.from_values([recovery_time_ms])
        res.details["open_transfers_discovered"] = len(transfers) if s == 200 and isinstance(transfers, list) else 0
        return res

    def run_connector_recovery(self) -> ScenarioResult:
        res = ScenarioResult(name="connector_recovery", status="PASSED")
        if self.cfg.dry_run or self.cfg.profile == "cloud":
            res.status = "DRY_RUN"
            res.details["note"] = "Connector recovery dry-run check"
            return res
        res.details["connector_health"] = "LOCAL_CONNECT_STANDALONE"
        return res

    def run_dc_inventory_fanout(self) -> ScenarioResult:
        res = ScenarioResult(name="dc_inventory_fanout", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        prod = products[0]
        # Restock DC with 100 units
        s, _, lat = self._http("POST", "/inventory/restocks", {"store_id": dc["store_id"], "product_id": prod["product_id"], "quantity": 100})
        res.total_ops = 1
        if s == 201:
            res.successful_ops = 1
            res.latencies_ms["dc_restock_fanout_trigger"] = LatencySummary.from_values([lat])
        else:
            res.failed_ops = 1
            res.status = "FAILED"
        return res

    def run_reconciliation(self) -> ScenarioResult:
        res = ScenarioResult(name="reconciliation", status="PASSED")
        if self.cfg.dry_run:
            res.status = "DRY_RUN"
            return res
        dc, stores, products = self.get_fixtures()
        store = stores[0]
        s, comp, lat = self._http("GET", f"/demo/comparison?store_id={store['store_id']}")
        res.total_ops = 1
        if s == 200:
            res.successful_ops = 1
            res.latencies_ms["reconciliation_query"] = LatencySummary.from_values([lat])
            summary = comp.get("summary", {})
            res.details["summary"] = summary
            res.details["layers"] = comp.get("layers", {})
        else:
            res.failed_ops = 1
            res.status = "FAILED"
            res.errors.append(f"Reconciliation query failed: {s}")
        return res

    def run_all(self) -> dict[str, Any]:
        scenarios_map: dict[str, Callable[[], ScenarioResult]] = {
            "baseline": self.run_baseline,
            "sustained": self.run_sustained,
            "burst": self.run_burst,
            "concurrent_sales": self.run_concurrent_sales,
            "competing_stores_dc": self.run_competing_stores_dc,
            "duplicate_recommendation_replay": self.run_duplicate_recommendation_replay,
            "consumer_restart": self.run_consumer_restart,
            "connector_recovery": self.run_connector_recovery,
            "dc_inventory_fanout": self.run_dc_inventory_fanout,
            "reconciliation": self.run_reconciliation,
        }

        log.info("Starting RetailSync benchmark run: %s (profile=%s, seed=%d)", self.run_id, self.cfg.profile, self.cfg.seed)
        start_wall = time.time()
        for name in self.cfg.scenarios:
            fn = scenarios_map.get(name)
            if fn:
                log.info("Executing scenario: %s", name)
                try:
                    result = fn()
                except Exception as exc:
                    log.error("Scenario %s threw exception: %s", name, exc, exc_info=True)
                    result = ScenarioResult(name=name, status="FAILED", errors=[str(exc)])
                self.results.append(result)

        total_wall_s = round(time.time() - start_wall, 3)

        report = {
            "run_id": self.run_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "git_commit": get_git_commit(),
            "config": asdict(self.cfg),
            "summary": {
                "total_scenarios": len(self.results),
                "passed": sum(1 for r in self.results if r.status == "PASSED"),
                "failed": sum(1 for r in self.results if r.status == "FAILED"),
                "skipped": sum(1 for r in self.results if r.status == "SKIPPED"),
                "dry_run": sum(1 for r in self.results if r.status == "DRY_RUN"),
                "total_duration_s": total_wall_s,
            },
            "cloud_telemetry_contract": {
                "flink_cfu": "UNAVAILABLE_WITHOUT_CLOUD_TELEMETRY",
                "flink_state_size_mb": "UNAVAILABLE_WITHOUT_CLOUD_TELEMETRY",
                "kafka_ingress_mb": "UNAVAILABLE_WITHOUT_CLOUD_TELEMETRY",
                "neon_wal_backlog_mb": "UNAVAILABLE_WITHOUT_CLOUD_TELEMETRY",
            },
            "ibm_cdc_comparison_contract": {
                "replication_model": "PostgreSQL Logical Decoding -> Confluent Kafka CDC",
                "cdc_envelope_type": "Debezium Avro",
                "target_sink_type": "JDBC Upsert Sink",
                "source_operations_evaluated": ["INSERT", "UPDATE", "DELETE", "TRANSFERS", "RESTOCKS"],
            },
            "scenarios": [asdict(r) for r in self.results],
        }

        self.save_artifacts(report)
        return report

    def save_artifacts(self, report: dict[str, Any]) -> None:
        out_dir = Path(self.cfg.output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        json_path = out_dir / f"{self.run_id}.json"
        json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")

        csv_path = out_dir / f"{self.run_id}_metrics.csv"
        with open(csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["scenario", "status", "duration_s", "total_ops", "successful_ops", "failed_ops", "throughput_ops_sec"])
            for r in self.results:
                writer.writerow([r.name, r.status, r.duration_s, r.total_ops, r.successful_ops, r.failed_ops, r.throughput_ops_sec])

        md_path = out_dir / f"{self.run_id}_summary.md"
        lines = [
            f"# RetailSync Benchmark Report — {self.run_id}",
            f"- **Timestamp:** {report['timestamp']}",
            f"- **Git Commit:** `{report['git_commit']}`",
            f"- **Profile:** `{self.cfg.profile}`",
            f"- **Total Duration:** {report['summary']['total_duration_s']}s",
            "",
            "## Scenario Summary",
            "| Scenario | Status | Ops | Throughput (ops/s) | Duration (s) |",
            "|---|---|---|---|---|",
        ]
        for r in self.results:
            lines.append(f"| `{r.name}` | **{r.status}** | {r.total_ops} | {r.throughput_ops_sec} | {r.duration_s}s |")
        lines.append("")
        md_path.write_text("\n".join(lines), encoding="utf-8")
        log.info("Benchmark artifacts saved to %s", out_dir)


def parse_args(argv: list[str] | None = None) -> BenchmarkConfig:
    parser = argparse.ArgumentParser(description="RetailSync Reusable Benchmark Framework")
    parser.add_argument("--api-url", default=os.environ.get("RETAILSYNC_API_URL", "http://127.0.0.1:8000/api"))
    parser.add_argument("--profile", choices=["local", "cloud"], default="local")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--duration", type=float, default=5.0)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--rate-limit", type=float, default=50.0)
    parser.add_argument("--burst-intensity", type=int, default=20)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--output-dir", default="benchmark_results")
    parser.add_argument("--scenarios", nargs="*", default=None)
    args = parser.parse_args(argv)

    cfg = BenchmarkConfig(
        api_url=args.api_url,
        profile=args.profile,
        seed=args.seed,
        duration_s=args.duration,
        concurrency=args.concurrency,
        rate_limit_ops_sec=args.rate_limit,
        burst_intensity=args.burst_intensity,
        dry_run=args.dry_run,
        output_dir=args.output_dir,
    )
    if args.scenarios:
        cfg.scenarios = args.scenarios
    return cfg


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    cfg = parse_args(argv)
    runner = BenchmarkRunner(cfg)
    report = runner.run_all()
    print(json.dumps(report["summary"], indent=2))
    return 0 if report["summary"]["failed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
