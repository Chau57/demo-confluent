from __future__ import annotations

import importlib.util
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLOUD_DIR = ROOT / "confluent" / "flink-cloud"
LOCAL_DIR = ROOT / "confluent" / "flink"


def load_deploy_module():
    spec = importlib.util.spec_from_file_location(
        "deploy_flink_cloud", ROOT / "confluent" / "scripts" / "deploy_flink_cloud.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def topics(sql: str) -> set[str]:
    return set(re.findall(r"`((?:retailsync\.cdc|inventory|customer|replenishment)\.[a-z_]+)`", sql))


def test_cloud_sql_mirrors_local_jobs_topic_for_topic() -> None:
    local = sorted(LOCAL_DIR.glob("[0-9][0-9]_*.sql"))
    cloud = sorted(CLOUD_DIR.glob("[0-9][0-9]_*.sql"))
    assert [p.name for p in cloud] == [p.name for p in local]
    for local_path, cloud_path in zip(local, cloud):
        local_topics = set(re.findall(r"'topic' = '([^']+)'", local_path.read_text(encoding="utf-8")))
        assert topics(cloud_path.read_text(encoding="utf-8")) == local_topics, cloud_path.name


def test_cloud_sql_is_one_insert_per_file_and_has_no_local_endpoints() -> None:
    deploy = load_deploy_module()
    for path in CLOUD_DIR.glob("[0-9][0-9]_*.sql"):
        sql = path.read_text(encoding="utf-8")
        statements = deploy.split_statements(sql)
        assert statements[-1].upper().startswith("INSERT INTO"), path.name
        assert sum(s.upper().startswith("INSERT INTO") for s in statements) == 1, path.name
        assert "kafka:29092" not in sql and "schema-registry:8081" not in sql, path.name
        assert "CURRENT_TIMESTAMP" not in sql, f"{path.name}: non-deterministic column in an updating query"
        for table in deploy.output_tables(statements):
            assert f"PRIMARY KEY" in sql and "'changelog.mode' = 'upsert'" in sql, table


def test_cloud_statement_names_are_stable() -> None:
    deploy = load_deploy_module()
    names = [deploy.job_name(p) for p in sorted(CLOUD_DIR.glob("[0-9][0-9]_*.sql"))]
    assert names == [
        "retailsync-inventory-availability",
        "retailsync-low-stock-alerts",
        "retailsync-customer-loyalty",
        "retailsync-replenishment-requests",
    ]


def test_low_stock_serving_sink_reads_the_upsert_key() -> None:
    import json

    config = json.loads(
        (ROOT / "confluent" / "connectors" / "serving-sink-low-stock-alerts.json").read_text(encoding="utf-8")
    )["config"]
    assert config["pk.mode"] == "record_key" and config["pk.fields"] == "alert_id"
