"""SPEC-005 validation suites.

Fast suite (always runs): helper logic, runner contract, lifecycle-script safety, UI/API wiring.
Live suite (opt-in): RETAILSYNC_E2E_LIVE=1 runs the real scenarios against the running stack.
Disruptive live cases (connector restart, Flink recovery) additionally need
RETAILSYNC_E2E_DISRUPTIVE=1. Live tests never assert latency envelopes (none are defined yet).
"""
from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from scripts import e2e_validation as e2e

ROOT = Path(__file__).resolve().parents[1]


def source(path: str) -> str:
    return (ROOT / path).read_text(encoding="utf-8")


# ── fast suite: runner helpers ───────────────────────────────────────────────

def test_missing_or_negative_intervals_are_not_measured() -> None:
    assert e2e.elapsed_ms(None, 1.0) == e2e.NOT_MEASURED
    assert e2e.elapsed_ms(1.0, None) == e2e.NOT_MEASURED
    assert e2e.elapsed_ms(2.0, 1.0) == e2e.NOT_MEASURED
    assert e2e.elapsed_ms(1.0, 1.25) == 250.0


def test_summary_ignores_unmeasured_and_never_invents_numbers() -> None:
    assert e2e.summarize([e2e.NOT_MEASURED, None]) == {
        "samples": 0, "min": "not measured", "median": "not measured", "max": "not measured"}
    stats = e2e.summarize([10.0, "not measured", 30.0])
    assert (stats["samples"], stats["min"], stats["median"], stats["max"]) == (2, 10.0, 20.0, 30.0)


def test_json_has_matches_exact_fields_only() -> None:
    assert e2e.json_has(b'{"a": 1, "b": "x"}', a=1)
    assert not e2e.json_has(b'{"a": 2}', a=1)
    assert not e2e.json_has(b"not json", a=1)
    assert not e2e.json_has(None, a=1)


def test_avro_availability_match_reads_ids_from_key_and_version_from_value() -> None:
    match = e2e.avro_availability_match("s1", "p1", 7)
    assert match(b'{"store_id": "s1", "product_id": "p1"}', b'{"source_version": 7, "quantity": 3}')
    assert not match(b'{"store_id": "s1", "product_id": "p1"}', b'{"source_version": 8}')
    assert not match(b'{"store_id": "s2", "product_id": "p1"}', b'{"source_version": 7}')
    assert not match(b"\x00\x00\x01\x86\xd8H00", b"\x00\x00\x01\x86\xd9")  # undecoded Avro never matches


def test_avro_decode_passes_through_non_avro_and_survives_decode_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    assert e2e.avro_decode(b'{"a": 1}', "t", "value") == b'{"a": 1}'
    assert e2e.avro_decode(None, "t", "key") == b""
    monkeypatch.setenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:1")  # unreachable registry
    monkeypatch.setattr(e2e, "_AVRO_DESERIALIZERS", {})
    raw = b"\x00\x00\x00\x00\x01garbage"
    assert e2e.avro_decode(raw, "t", "value") == raw


def test_kafka_auth_is_empty_for_local_and_sasl_for_cloud(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KAFKA_SECURITY_PROTOCOL", raising=False)
    assert e2e.kafka_auth() == {}
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_SASL_USERNAME", "u")
    monkeypatch.setenv("KAFKA_SASL_PASSWORD", "p")
    auth = e2e.kafka_auth()
    assert auth["security.protocol"] == "SASL_SSL" and auth["sasl.mechanism"] == "PLAIN"
    assert auth["sasl.username"] == "u" and auth["sasl.password"] == "p"


def test_wait_for_is_bounded_and_records_first_seen() -> None:
    calls = {"n": 0}

    def flaky() -> bool:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient")
        return calls["n"] >= 3

    seen = e2e.wait_for({"ok": flaky, "never": lambda: False}, timeout=0.3, poll=0.01)
    assert seen["ok"] is not None and seen["never"] is None


def test_scenario_status_requires_checks_and_reports_skips() -> None:
    scn = e2e.Scenario("s", "c", 1.0)
    assert scn.status == "FAILED"  # no evidence is not a pass
    scn.check("a", True)
    assert scn.status == "PASSED"
    scn.check("b", False, "why")
    assert scn.status == "FAILED"
    skipped = e2e.Scenario("s", "c", 1.0, skipped="reason")
    assert skipped.status == "SKIPPED"


def test_report_traces_metrics_to_timestamps_and_counts_correctness() -> None:
    passed = e2e.Scenario("p", "c", 5.0)
    passed.check("x", True)
    passed.observed["sale"] = {"source_commit": 1.0, "serving_visible": 1.5}
    passed.metrics["sale"] = {"end_to_end_visibility_ms": e2e.elapsed_ms(1.0, 1.5), "flink_latency_ms": e2e.NOT_MEASURED}
    failed = e2e.Scenario("f", "c", 5.0)
    failed.check("y", False)
    report = e2e.build_report("run", e2e.Config(), [passed, failed, e2e.Scenario("k", "c", 5.0, skipped="n/a")], 0.0)
    assert report["metric_summary"]["end_to_end_visibility_ms"]["median"] == 500.0
    assert report["metric_summary"]["flink_latency_ms"]["samples"] == 0
    assert report["correctness"] == {
        "scenarios_passed": 1, "scenarios_failed": 1, "scenarios_skipped": 1,
        "checks_passed": 1, "checks_failed": 1}
    assert "not a performance claim" in report["timeout_note"]
    assert report["scenarios"][0]["observed"]["sale"]["source_commit"] == 1.0
    json.dumps(report)  # evidence must be serialisable


def _report_with_metrics() -> dict:
    scn = e2e.Scenario("completed_sale", "c", 5.0)
    scn.check("x", True)
    scn.metrics["sale"] = {
        "end_to_end_visibility_ms": 1500.0,
        "cdc_latency_ms": 250.0,
        "flink_latency_ms": e2e.NOT_MEASURED,
    }
    return e2e.build_report("run", e2e.Config(), [scn], 1_700_000_000.0)


def test_pushgateway_payload_exports_seconds_and_skips_unmeasured() -> None:
    payload = e2e.pushgateway_payload(_report_with_metrics())
    assert ('retailsync_e2e_latency_seconds{scenario="completed_sale",step="sale",'
            'stage="end_to_end_visibility"} 1.500000') in payload
    assert 'stage="cdc_latency"} 0.250000' in payload
    assert "flink_latency" not in payload  # 'not measured' is never exported as a number
    assert "retailsync_e2e_last_run_timestamp_seconds 1700000000.000" in payload


def test_push_to_gateway_puts_to_job_group_and_rejects_non_http_urls(monkeypatch: pytest.MonkeyPatch) -> None:
    sent = {}

    class FakeResponse:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def fake_urlopen(request, timeout):
        sent.update(url=request.full_url, method=request.get_method(), body=request.data)
        return FakeResponse()

    monkeypatch.setattr(e2e.urllib.request, "urlopen", fake_urlopen)
    e2e.push_to_gateway("http://127.0.0.1:9091/", _report_with_metrics())
    assert sent["url"] == "http://127.0.0.1:9091/metrics/job/retailsync_e2e"
    assert sent["method"] == "PUT"
    assert b"retailsync_e2e_latency_seconds" in sent["body"]
    with pytest.raises(ValueError):
        e2e.push_to_gateway("file:///etc/passwd", _report_with_metrics())


def test_runner_has_the_four_required_scenarios_and_resilience_cases() -> None:
    assert e2e.DEFAULT_SCENARIOS == ["completed_sale", "low_stock_transition", "partial_return"]
    for name in ("duplicate_events", "concurrent_sale", "connector_restart", "flink_recovery", "throughput_burst"):
        assert name in e2e.SCENARIOS
    assert e2e.DISRUPTIVE == {"connector_restart", "flink_recovery"}


def test_runner_refuses_disruptive_scenarios_without_flag() -> None:
    with pytest.raises(SystemExit):
        e2e.main(["--scenarios", "connector_restart", "--evidence-dir", str(ROOT / ".pytest_cache" / "e2e")])


def test_runner_reports_unreachable_stack_without_running_scenarios(monkeypatch: pytest.MonkeyPatch, capsys, tmp_path) -> None:
    monkeypatch.setenv("RETAILSYNC_API_URL", "http://127.0.0.1:9")
    monkeypatch.setenv("RETAILSYNC_E2E_SOURCE_DB_URL", "postgresql://u:p@127.0.0.1:9/db")
    monkeypatch.setenv("RETAILSYNC_E2E_TARGET_DB_URL", "postgresql://u:p@127.0.0.1:9/db")
    assert e2e.main(["--evidence-dir", str(tmp_path)]) == 2
    assert "Preflight failed" in capsys.readouterr().err
    assert not list(tmp_path.iterdir())  # no fabricated evidence


def test_runner_contains_no_hardcoded_latency_envelopes_or_synthetic_results() -> None:
    text = source("scripts/e2e_validation.py")
    assert not re.search(r"assert[^\n]*_ms\s*[<>]=?\s*\d", text)
    assert "random" not in text and "sleep(" in text  # polling only, no simulated results
    assert text.count("not measured") >= 1


def test_connectors_and_serving_sinks_are_idempotent_for_duplicate_delivery() -> None:
    for name in ("serving-sink-inventory-availability", "serving-sink-low-stock-alerts"):
        cfg = json.loads(source(f"confluent/connectors/{name}.json"))["config"]
        assert cfg["insert.mode"] == "upsert", name
        assert cfg["auto.create"] == "false"


# ── fast suite: lifecycle safety ─────────────────────────────────────────────

def test_demo_script_exposes_full_lifecycle_and_delegates_to_safe_scripts() -> None:
    demo = source("scripts/demo.sh")
    for command in ("provision)", "deploy)", "seed)", "run)", "inspect)", "cleanup)"):
        assert command in demo
    assert "infrastructure/scripts/destroy.sh" in demo or '"${INFRA}/destroy.sh"' in demo
    assert "--execute" in demo  # documented as opt-in only
    assert not re.search(r"docker\s+(rm|volume rm|system prune|compose down)", demo)
    assert "retailsync" in demo and "Remaining RetailSync resources" in demo


def test_provision_and_deploy_are_idempotent_by_construction() -> None:
    provision = source("infrastructure/scripts/provision.sh")
    assert "--if-not-exists" in provision and "up -d" in provision
    connectors = source("confluent/scripts/register_connectors.sh")
    assert "-X PUT" in connectors and "/config" in connectors  # PUT /config creates or updates
    flink = source("confluent/scripts/deploy_flink_jobs.sh")
    assert "--if-not-exists" in flink
    for ddl in ("01_inventory_availability", "02_low_stock_alerts"):
        assert "CREATE TABLE IF NOT EXISTS" in source(f"confluent/flink/{ddl}.sql")


def test_cleanup_defaults_to_dry_run_and_gates_volume_deletion() -> None:
    destroy = source("infrastructure/scripts/destroy.sh")
    assert "EXECUTE=false" in destroy
    assert "Dry run only" in destroy
    assert "delete-retailsync-volumes" in destroy
    assert "Cleanup incomplete; project containers remain" in destroy
    assert "No cloud, non-Compose, or unrelated resources" in destroy
    assert "docker system prune" not in destroy and "docker rm" not in destroy


def test_cleanup_dry_run_changes_nothing_when_docker_is_available() -> None:
    bash = subprocess.run(["bash", "-c", "command -v docker"], capture_output=True, text=True)
    if bash.returncode:
        pytest.skip("bash with docker is not available")
    before = subprocess.run(["docker", "ps", "-aq"], capture_output=True, text=True).stdout
    result = subprocess.run(["bash", "infrastructure/scripts/destroy.sh", "--dry-run"], cwd=ROOT,
                            capture_output=True, text=True, timeout=60)
    after = subprocess.run(["docker", "ps", "-aq"], capture_output=True, text=True).stdout
    assert result.returncode == 0 and "Dry run only" in result.stdout
    assert before == after


# ── fast suite: UI/API uses real backend data ────────────────────────────────

def test_ui_reads_real_backend_endpoints_and_has_no_mock_data() -> None:
    admin = source("backend/static/admin.js")
    customer = source("backend/static/customer.js")
    assert 'const API = "/api"' in admin and "fetch(`${API}${path}`" in admin
    assert 'const API = "/api"' in customer and "fetch(`${API}${path}`" in customer
    for endpoint in ('"/stores?', '"/products?', '"/orders"', '"/inventory/restocks"', "/demo/comparison", '"/transfers'):
        assert endpoint in admin or f"`{endpoint}" in admin, endpoint
    for endpoint in ('"/stores"', '"/products?', "/inventory?store_id", '"/orders"', "/receive", "/returns"):
        assert endpoint in customer, endpoint
    # uuid() uses Math.random only to build Idempotency-Key values; no fake data.
    assert not re.search(r"faker|mockData|MOCK_", admin + customer)


def test_backend_serving_reads_come_from_serving_db_not_streaming_clients() -> None:
    serving = source("backend/routers/serving.py")
    assert "get_serving_db" in serving and "kafka" not in serving.lower()
    compose = source("docker-compose.yml")
    backend = compose.split("  backend:", 1)[1].split("\nvolumes:", 1)[0]
    assert "SERVING_DB_URL" in backend
    depends = backend.split("    depends_on:", 1)[1].split("    volumes:", 1)[0]
    assert "postgres-confluent-target" not in depends  # writes never wait on the replica


# ── live suite (real services) ───────────────────────────────────────────────

LIVE = os.getenv("RETAILSYNC_E2E_LIVE") == "1"
DISRUPTIVE_LIVE = LIVE and os.getenv("RETAILSYNC_E2E_DISRUPTIVE") == "1"


def run_live(names: list[str], tmp_path: Path, *extra: str) -> dict:
    code = e2e.main(["--scenarios", ",".join(names), "--evidence-dir", str(tmp_path), *extra])
    files = sorted(tmp_path.glob("e2e-*.json"))
    assert files, f"runner produced no evidence (exit {code}); preflight failed?"
    report = json.loads(files[-1].read_text(encoding="utf-8"))
    failed = [(s["name"], [c for c in s["checks"] if not c["passed"]]) for s in report["scenarios"] if s["status"] == "FAILED"]
    assert code == 0 and not failed, failed
    return report


@pytest.mark.skipif(not LIVE, reason="set RETAILSYNC_E2E_LIVE=1 with the full stack running")
def test_live_demo_scenarios_pass_with_traceable_metrics(tmp_path: Path) -> None:
    report = run_live(e2e.DEFAULT_SCENARIOS, tmp_path)
    assert report["correctness"]["scenarios_passed"] == len(e2e.DEFAULT_SCENARIOS)
    for scenario in report["scenarios"]:
        for label, group in scenario["metrics"].items():
            for metric, value in group.items():
                if isinstance(value, (int, float)):
                    ts = scenario["observed"][label]
                    assert any(isinstance(v, (int, float)) for v in ts.values()), (scenario["name"], label, metric)


@pytest.mark.skipif(not LIVE, reason="set RETAILSYNC_E2E_LIVE=1 with the full stack running")
def test_live_concurrent_sale_and_duplicate_events_preserve_results(tmp_path: Path) -> None:
    report = run_live(["concurrent_sale", "duplicate_events"], tmp_path)
    assert report["correctness"]["scenarios_failed"] == 0


@pytest.mark.skipif(not DISRUPTIVE_LIVE, reason="set RETAILSYNC_E2E_LIVE=1 and RETAILSYNC_E2E_DISRUPTIVE=1")
def test_live_connector_restart_and_flink_recovery_preserve_results(tmp_path: Path) -> None:
    report = run_live(["connector_restart", "flink_recovery"], tmp_path, "--allow-disruptive")
    assert report["correctness"]["scenarios_passed"] == 2
