from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

ENV = {
    "KAFKA_SASL_USERNAME": "key",
    "KAFKA_SASL_PASSWORD": "kafka-pw-123",
    "SOURCE_DB_PUBLIC_HOST": "source.example.com",
    "SOURCE_DB_PUBLIC_PORT": "5432",
    "TARGET_DB_PUBLIC_HOST": "target.example.com",
    "TARGET_DB_PUBLIC_PORT": "5434",
    "DEBEZIUM_PASS": "dbz-pw-123",
    "CDC_CONFLUENT_WRITER_PASS": "writer-pw-123",
}


def load_module():
    spec = importlib.util.spec_from_file_location(
        "deploy_managed_connectors", ROOT / "confluent" / "scripts" / "deploy_managed_connectors.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture()
def configs(monkeypatch):
    # .env may be loaded into the process by other tests; these overrides would change db.name.
    for key in ("SOURCE_DB_NAME", "TARGET_DB_NAME"):
        monkeypatch.delenv(key, raising=False)
    for key, value in ENV.items():
        monkeypatch.setenv(key, value)
    module = load_module()
    return module, module.build_configs()


def test_every_local_connector_has_a_managed_counterpart(configs) -> None:
    _, built = configs
    assert len(built) == 15
    classes = [c["connector.class"] for c in built.values()]
    assert classes.count("PostgresCdcSourceV2") == 2 and classes.count("PostgresSink") == 13


def test_sources_keep_the_cdc_topic_contract(configs) -> None:
    _, built = configs
    for name in ("retailsync-debezium-reference", "retailsync-debezium-transactions"):
        source = built[name]
        assert source["transforms.reroute.replacement"] == "retailsync.cdc.$1", name
        assert source["after.state.only"] == "true", name  # managed sinks cannot unwrap the envelope
        assert source["database.hostname"] == "source.example.com", name
    assert built["retailsync-debezium-reference"]["topic.prefix"] != built["retailsync-debezium-transactions"]["topic.prefix"]


def test_sinks_read_the_same_topics_and_keys_as_the_local_sinks(configs) -> None:
    import json

    module, built = configs
    for path in (ROOT / "confluent" / "connectors").glob("*sink*.json"):
        local = json.loads(path.read_text(encoding="utf-8"))["config"]
        managed = built[json.loads(path.read_text(encoding="utf-8"))["name"]]
        assert managed["topics"] == local["topics"], path.name
        assert managed["pk.fields"] == local["pk.fields"], path.name
        assert managed["db.name"] == "retail_confluent_target", path.name
        # Replication sinks convert Debezium's ISO-8601 timestamp strings; serving sinks need no SMT.
        table = local["topics"].removeprefix(module.CDC_PREFIX)
        has_ts = table in module.CDC_TABLES and any(c[1] == "ts" for c in module.CDC_TABLES[table]["columns"])
        assert ("transforms" in managed) == has_ts, path.name


def test_redact_hides_every_secret(configs) -> None:
    module, built = configs
    shown = str([module.redact(c) for c in built.values()])
    for secret in ("kafka-pw-123", "dbz-pw-123", "writer-pw-123"):
        assert secret not in shown
