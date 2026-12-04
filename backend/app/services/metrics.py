"""Application-level observability and metrics tracker for RetailSync."""
from __future__ import annotations

import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("retailsync.metrics")


@dataclass
class MetricsRegistry:
    start_time: float = field(default_factory=time.time)
    http_requests: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    http_durations_ms: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    transactions_total: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    transactions_failed: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    replenishment_outcomes: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    reconciliation_checks: dict[str, int] = field(default_factory=lambda: defaultdict(int))

    def record_http(self, method: str, path: str, status_code: int, duration_ms: float) -> None:
        key = f"{method} {path} -> {status_code}"
        self.http_requests[key] += 1
        durations = self.http_durations_ms[f"{method} {path}"]
        durations.append(duration_ms)
        if len(durations) > 1000:
            durations.pop(0)

    def record_transaction(self, op_type: str, success: bool, error_code: str | None = None) -> None:
        self.transactions_total[op_type] += 1
        if not success:
            err_key = f"{op_type}:{error_code or 'UNKNOWN'}"
            self.transactions_failed[err_key] += 1

    def record_replenishment(self, outcome: str) -> None:
        self.replenishment_outcomes[outcome] += 1

    def record_reconciliation(self, status: str) -> None:
        self.reconciliation_checks[status] += 1

    def snapshot(self) -> dict[str, Any]:
        uptime_s = round(time.time() - self.start_time, 2)
        total_requests = sum(self.http_requests.values())
        return {
            "uptime_seconds": uptime_s,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "http_requests_total": total_requests,
            "http_requests_by_endpoint": dict(self.http_requests),
            "transactions_total": dict(self.transactions_total),
            "transactions_failed": dict(self.transactions_failed),
            "replenishment_outcomes": dict(self.replenishment_outcomes),
            "reconciliation_checks": dict(self.reconciliation_checks),
        }

    def prometheus_format(self) -> str:
        lines = [
            "# HELP retailsync_uptime_seconds Process uptime in seconds",
            "# TYPE retailsync_uptime_seconds gauge",
            f"retailsync_uptime_seconds {round(time.time() - self.start_time, 2)}",
            "",
            "# HELP retailsync_transactions_total Total retail business transactions executed",
            "# TYPE retailsync_transactions_total counter",
        ]
        for op, count in self.transactions_total.items():
            lines.append(f'retailsync_transactions_total{{operation="{op}"}} {count}')

        lines.extend([
            "",
            "# HELP retailsync_transactions_failed_total Total failed business transactions",
            "# TYPE retailsync_transactions_failed_total counter",
        ])
        for err_key, count in self.transactions_failed.items():
            parts = err_key.split(":", 1)
            op = parts[0]
            err = parts[1] if len(parts) > 1 else "UNKNOWN"
            lines.append(f'retailsync_transactions_failed_total{{operation="{op}",error="{err}"}} {count}')

        lines.extend([
            "",
            "# HELP retailsync_replenishment_signals_total Replenishment signals handled by outcome",
            "# TYPE retailsync_replenishment_signals_total counter",
        ])
        for outcome, count in self.replenishment_outcomes.items():
            lines.append(f'retailsync_replenishment_signals_total{{outcome="{outcome}"}} {count}')

        lines.extend([
            "",
            "# HELP retailsync_http_requests_total Total HTTP requests served",
            "# TYPE retailsync_http_requests_total counter",
        ])
        for key, count in self.http_requests.items():
            lines.append(f'retailsync_http_requests_total{{endpoint="{key}"}} {count}')

        return "\n".join(lines) + "\n"


metrics = MetricsRegistry()
