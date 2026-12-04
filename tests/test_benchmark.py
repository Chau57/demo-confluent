"""Unit and integration tests for the RetailSync Benchmark Framework."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import benchmark as bm

ROOT = Path(__file__).resolve().parents[1]


def test_percentile_calculation() -> None:
    data = [10.0, 20.0, 30.0, 40.0, 50.0]
    assert bm.percentile(data, 50.0) == 30.0
    assert bm.percentile(data, 90.0) == 46.0
    assert bm.percentile([], 50.0) is None


def test_latency_summary_from_values() -> None:
    summary = bm.LatencySummary.from_values([10.0, 20.0, 30.0, 40.0, 50.0])
    assert summary.count == 5
    assert summary.min_ms == 10.0
    assert summary.max_ms == 50.0
    assert summary.mean_ms == 30.0
    assert summary.p50_ms == 30.0


def test_benchmark_config_parsing() -> None:
    cfg = bm.parse_args(["--profile", "cloud", "--seed", "123", "--duration", "15.0", "--dry-run"])
    assert cfg.profile == "cloud"
    assert cfg.seed == 123
    assert cfg.duration_s == 15.0
    assert cfg.dry_run is True


def test_dry_run_executes_all_scenarios_and_saves_artifacts(tmp_path: Path) -> None:
    cfg = bm.BenchmarkConfig(
        dry_run=True,
        output_dir=str(tmp_path),
        duration_s=1.0,
    )
    runner = bm.BenchmarkRunner(cfg)
    report = runner.run_all()

    assert report["summary"]["total_scenarios"] == 10
    assert report["summary"]["dry_run"] == 10
    assert report["summary"]["failed"] == 0

    json_files = list(tmp_path.glob("*.json"))
    csv_files = list(tmp_path.glob("*.csv"))
    md_files = list(tmp_path.glob("*.md"))

    assert len(json_files) == 1
    assert len(csv_files) == 1
    assert len(md_files) == 1

    saved_data = json.loads(json_files[0].read_text(encoding="utf-8"))
    assert saved_data["run_id"] == runner.run_id
    assert "ibm_cdc_comparison_contract" in saved_data
    assert "cloud_telemetry_contract" in saved_data
