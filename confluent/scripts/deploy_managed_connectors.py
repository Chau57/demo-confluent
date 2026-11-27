#!/usr/bin/env python3
"""Deploy the RetailSync connectors as fully managed connectors on Confluent Cloud.

Why: self-managed Connect workers (docker-compose.cloud.yml) are invisible to the Cloud
"Connectors" page, so Stream Lineage cannot draw them as connector nodes. Fully managed
connectors are linked to their topics automatically, which gives the same picture as
the "Pipeline overview" in docs/data-lineage.md:

    CDC source -> retailsync.cdc.* -> Flink statements -> serving topics -> sinks

The managed configs are derived from confluent/connectors/*.json so there is one source of truth.
Managed connectors run in Confluent's network, so the databases must be reachable from the internet
(public endpoint or TCP tunnel) and must have TLS enabled. Set, in the root .env (git-ignored):

    SOURCE_DB_PUBLIC_HOST / SOURCE_DB_PUBLIC_PORT    reachable address of retail_source
    TARGET_DB_PUBLIC_HOST / TARGET_DB_PUBLIC_PORT    reachable address of retail_confluent_target
    DEBEZIUM_PASS, CDC_CONFLUENT_WRITER_PASS         database passwords (already used locally)
    DB_SSLMODE                                       optional, default "require"

Kafka credentials come from infrastructure/.env (KAFKA_SASL_USERNAME / KAFKA_SASL_PASSWORD) and the
cluster/environment from the root .env. The Confluent CLI must be logged in (`confluent login`).
Secrets are never printed; `plan` redacts them.

Usage:
    python confluent/scripts/deploy_managed_connectors.py plan
    python confluent/scripts/deploy_managed_connectors.py deploy [--only NAME]
    python confluent/scripts/deploy_managed_connectors.py status
    python confluent/scripts/deploy_managed_connectors.py delete [--only NAME]
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))
from register_schemas import CDC_PREFIX, CDC_TABLES  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
CONNECTORS_DIR = ROOT / "confluent" / "connectors"
SECRET_KEYS = {"kafka.api.secret", "database.password", "connection.password"}

# Debezium names topics <topic.prefix>.<schema>.<table>; the repo's contract is retailsync.cdc.<table>.
# The prefix differs per connector (retailsync-ref, retailsync-txn), so the regex only keys on ".public.".
ROUTE_REGEX = r".*\.public\.(.*)"
ROUTE_REPLACEMENT = "retailsync.cdc.$1"


def load_env() -> None:
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")
    load_dotenv(ROOT / "infrastructure" / ".env")


def need(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise SystemExit(f"Set {name} (see the docstring of {Path(__file__).name})")
    return value


def kafka_auth() -> dict[str, str]:
    return {
        "kafka.auth.mode": "KAFKA_API_KEY",
        "kafka.api.key": need("KAFKA_SASL_USERNAME"),
        "kafka.api.secret": need("KAFKA_SASL_PASSWORD"),
    }


def managed_source(local: dict[str, str]) -> dict[str, str]:
    """Self-managed Debezium config -> PostgresCdcSourceV2.

    after.state.only=true because managed sink connectors have no ExtractNewRecordState SMT, so the
    topics must already carry flat rows (the self-managed sinks unwrapped the envelope themselves).
    """
    return {
        "connector.class": "PostgresCdcSourceV2",
        "name": local["name"],
        **kafka_auth(),
        "database.hostname": need("SOURCE_DB_PUBLIC_HOST"),
        "database.port": need("SOURCE_DB_PUBLIC_PORT"),
        "database.user": local["database.user"],
        "database.password": need("DEBEZIUM_PASS"),
        "database.dbname": os.environ.get("SOURCE_DB_NAME", "").strip() or local["database.dbname"],
        "database.sslmode": os.environ.get("DB_SSLMODE", "require"),
        "topic.prefix": local["topic.prefix"],
        "slot.name": local["slot.name"],
        "publication.name": local["publication.name"],
        "publication.autocreate.mode": local["publication.autocreate.mode"],
        "table.include.list": local["table.include.list"],
        "snapshot.mode": local["snapshot.mode"],
        "heartbeat.interval.ms": local["heartbeat.interval.ms"],
        "tombstones.on.delete": local["tombstones.on.delete"],
        "output.data.format": "AVRO",
        "output.key.format": "AVRO",
        "after.state.only": "true",
        "transforms": "reroute",
        "transforms.reroute.type": "io.confluent.connect.cloud.transforms.TopicRegexRouter",
        "transforms.reroute.regex": ROUTE_REGEX,
        "transforms.reroute.replacement": ROUTE_REPLACEMENT,
        "tasks.max": local["tasks.max"],
    }


def managed_sink(local: dict[str, str]) -> dict[str, str]:
    """Self-managed JdbcSinkConnector config -> PostgresSink (rows are already flat)."""
    db_name = os.environ.get("TARGET_DB_NAME", "").strip() or urlparse(local["connection.url"].removeprefix("jdbc:")).path.lstrip("/")
    cfg = {
        "connector.class": "PostgresSink",
        "name": local["name"],
        **kafka_auth(),
        "connection.host": need("TARGET_DB_PUBLIC_HOST"),
        "connection.port": need("TARGET_DB_PUBLIC_PORT"),
        "connection.user": local["connection.user"],
        "connection.password": need("CDC_CONFLUENT_WRITER_PASS"),
        "db.name": db_name,
        "ssl.mode": os.environ.get("DB_SSLMODE", "require"),
        "topics": local["topics"],
        "table.name.format": local["table.name.format"],
        "input.data.format": "AVRO",
        "input.key.format": "AVRO",
        "insert.mode": local["insert.mode"].upper(),
        "pk.mode": local["pk.mode"],
        "pk.fields": local["pk.fields"],
        "delete.enabled": local["delete.enabled"],
        "auto.create": local["auto.create"],
        "auto.evolve": local["auto.evolve"],
        "tasks.max": local["tasks.max"],
    }
    # The managed source adds a "__deleted" field the target tables do not have, and auto.evolve is
    # off, so only write real columns.
    table = local["topics"].removeprefix(CDC_PREFIX)
    if table in CDC_TABLES:
        # The target keeps the source's foreign keys and triggers, and each table is its own topic, so a
        # child row can arrive before its parent. Do not divert such a record to the DLQ (it would be
        # lost for good): stop at it and retry from the same offset until the parent has been written.
        cfg["errors.tolerance"] = "none"
        cfg["auto.restart.on.user.error"] = "true"
        columns = CDC_TABLES[table]["columns"]
        cfg["fields.whitelist"] = ",".join(c[0] for c in columns)
        # Debezium sends timestamptz as ISO-8601 strings (e.g. 2026-11-25T03:13:07.008639Z), which the
        # managed sink would bind as varchar and Postgres rejects (SQLState 42804). Convert them to
        # Connect Timestamps first. SimpleDateFormat stops at the end of the pattern, so the variable
        # length fraction and the trailing "Z" (Debezium always emits UTC) are ignored; sub-second
        # precision is therefore truncated.
        ts_fields = [c[0] for c in columns if c[1] == "ts"]
        if ts_fields:
            aliases = [f"ts{i}" for i in range(len(ts_fields))]
            cfg["transforms"] = ",".join(aliases)
            for alias, field in zip(aliases, ts_fields):
                cfg[f"transforms.{alias}.type"] = "org.apache.kafka.connect.transforms.TimestampConverter$Value"
                cfg[f"transforms.{alias}.field"] = field
                cfg[f"transforms.{alias}.target.type"] = "Timestamp"
                cfg[f"transforms.{alias}.format"] = "yyyy-MM-dd'T'HH:mm:ss"
    return cfg


def build_configs() -> dict[str, dict[str, str]]:
    configs: dict[str, dict[str, str]] = {}
    for path in sorted(CONNECTORS_DIR.glob("*.json")):
        doc = json.loads(path.read_text(encoding="utf-8"))
        local = {"name": doc["name"], **doc["config"]}
        if local["connector.class"].endswith("PostgresConnector"):
            configs[doc["name"]] = managed_source(local)
        elif local["connector.class"].endswith("JdbcSinkConnector"):
            configs[doc["name"]] = managed_sink(local)
        else:
            raise SystemExit(f"{path.name}: unsupported connector.class {local['connector.class']}")
    return configs


def redact(cfg: dict[str, str]) -> dict[str, str]:
    return {k: ("****" if k in SECRET_KEYS else v) for k, v in cfg.items()}


def confluent(*args: str) -> str:
    result = subprocess.run(["confluent", *args], capture_output=True, text=True, timeout=180)
    if result.returncode != 0:
        # CLI stderr never echoes config-file contents; still print only the first lines.
        raise SystemExit("confluent " + " ".join(args[:3]) + " failed:\n" + "\n".join(result.stderr.splitlines()[:8]))
    return result.stdout


def scope() -> list[str]:
    return ["--cluster", need("CONFLUENT_CLUSTER_NAME"), "--environment", need("CONFLUENT_ENVIRONMENT_ID")]


def existing() -> dict[str, dict]:
    rows = json.loads(confluent("connect", "cluster", "list", *scope(), "-o", "json") or "[]")
    return {row["name"]: row for row in rows}


def with_config_file(cfg: dict[str, str], action) -> None:
    fd, name = tempfile.mkstemp(suffix=".json", prefix="managed-connector-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(cfg, handle)
        action(name)
    finally:
        os.remove(name)


def deploy(configs: dict[str, dict[str, str]]) -> None:
    present = existing()
    for name, cfg in configs.items():
        if name in present:
            with_config_file(cfg, lambda f: confluent("connect", "cluster", "update", present[name]["id"], "--config-file", f, *scope()))
            print(f"updated  {name}")
        else:
            with_config_file(cfg, lambda f: confluent("connect", "cluster", "create", "--config-file", f, *scope()))
            print(f"created  {name}")


def status() -> int:
    present = existing()
    mine = {n: r for n, r in present.items() if n.startswith("retailsync-")}
    for name, row in sorted(mine.items()):
        print(f'{name:<52} {row.get("id", ""):<12} {row.get("status", "")}')
    print(f"{len(mine)} RetailSync managed connectors")
    return 0 if mine and all(r.get("status") == "RUNNING" for r in mine.values()) else 1


def delete(names: list[str]) -> None:
    present = existing()
    for name in names:
        if name in present:
            confluent("connect", "cluster", "delete", present[name]["id"], "--force", *scope())
            print(f"deleted  {name}")
        else:
            print(f"missing  {name}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["plan", "deploy", "status", "delete"])
    parser.add_argument("--only", action="append", default=[], help="Limit to this connector name (repeatable).")
    args = parser.parse_args()

    load_env()
    if args.action == "status":
        return status()
    configs = build_configs()
    if args.only:
        configs = {n: c for n, c in configs.items() if n in args.only}
    if not configs:
        raise SystemExit("No matching connectors")
    if args.action == "plan":
        for name, cfg in configs.items():
            print(json.dumps(redact(cfg), indent=2))
        print(f"{len(configs)} managed connectors (nothing sent)")
    elif args.action == "deploy":
        deploy(configs)
        print("Check progress with: python confluent/scripts/deploy_managed_connectors.py status")
    else:
        delete(list(configs))
    return 0


if __name__ == "__main__":
    sys.exit(main())
