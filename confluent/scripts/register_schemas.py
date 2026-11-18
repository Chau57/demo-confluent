#!/usr/bin/env python3
"""Generate and register Schema Registry contracts for every RetailSync topic.

Covers the eleven CDC topics, the Debezium heartbeat topic, the three Kafka Connect
internal topics and the Python smoke topic. Per docs/architecture.md and
docs/cdc-contracts.md, CDC topics carry the full Debezium envelope (Flink reads them with
debezium-avro-confluent; JDBC sinks unwrap at the consumer boundary). Schemas follow what
Debezium PostgreSQL 2.5 + ByLogicalTableRouter emits. They were written from the Debezium
source and docs, not compared with a live connector's registration.

Usage:
    python confluent/scripts/register_schemas.py export              # write confluent/schemas/
    python confluent/scripts/register_schemas.py register --dry-run  # show plan only
    python confluent/scripts/register_schemas.py register            # register in Schema Registry
    python confluent/scripts/register_schemas.py register --replace-incompatible
        # delete and re-register subjects whose existing schema is not BACKWARD
        # compatible (e.g. moving from the Debezium envelope to flat rows). Only use
        # on topics that are empty or that you are prepared to reset.

Credentials come from infrastructure/.env (SCHEMA_REGISTRY_URL, SCHEMA_REGISTRY_API_KEY,
SCHEMA_REGISTRY_API_SECRET) or the process environment. Secrets are never printed.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_DIR = ROOT / "confluent" / "schemas"
REQUEST_TIMEOUT_SECONDS = 30
CDC_PREFIX = "retailsync.cdc."
KEY_UNIQUENESS_FIELD = "__dbz__physicalTableIdentifier"  # added by ByLogicalTableRouter

# --------------------------------------------------------------------------- columns
# kind: uuid | text | bool | int | long | money | ts | enum:<VALUES>
# (name, kind, nullable, constant_default)
# DB_DEFAULT marks columns whose Postgres DEFAULT is a function (gen_random_uuid(), now()).
# Debezium cannot evaluate those, so it emits the type's zero value as the Avro default.
DB_DEFAULT = "<db-default>"
DB_DEFAULT_VALUES = {"uuid": "00000000-0000-0000-0000-000000000000", "ts": "1970-01-01T00:00:00.000000Z"}
Column = tuple[str, str, bool, Any]

CDC_TABLES: dict[str, dict[str, Any]] = {
    "categories": {
        "key": ["category_id"],
        "columns": [
            ("category_id", "uuid", False, DB_DEFAULT),
            ("name", "text", False, None),
            ("created_at", "ts", False, DB_DEFAULT),
        ],
    },
    "products": {
        "key": ["product_id"],
        "columns": [
            ("product_id", "uuid", False, DB_DEFAULT),
            ("sku", "text", False, None),
            ("category_id", "uuid", False, None),
            ("name", "text", False, None),
            ("unit_price", "money", False, None),
            ("low_stock_threshold", "int", False, 10),
            ("active", "bool", False, True),
            ("created_at", "ts", False, DB_DEFAULT),
            ("updated_at", "ts", False, DB_DEFAULT),
        ],
    },
    "stores": {
        "key": ["store_id"],
        "columns": [
            ("store_id", "uuid", False, DB_DEFAULT),
            ("code", "text", False, None),
            ("name", "text", False, None),
            ("location", "text", True, None),
            ("active", "bool", False, True),
            ("created_at", "ts", False, DB_DEFAULT),
            # Added by db/migrations/005_stock_transfers.sql, so it sits after created_at.
            ("node_type", "text", False, "STORE"),
        ],
    },
    "customers": {
        "key": ["customer_id"],
        "columns": [
            ("customer_id", "uuid", False, DB_DEFAULT),
            ("email", "text", True, None),
            ("phone", "text", True, None),
            ("name", "text", False, None),
            ("active", "bool", False, True),
            ("created_at", "ts", False, DB_DEFAULT),
        ],
    },
    "inventory_balances": {
        "key": ["store_id", "product_id"],
        "columns": [
            ("store_id", "uuid", False, None),
            ("product_id", "uuid", False, None),
            ("quantity", "int", False, 0),
            ("version", "long", False, 1),
            ("updated_at", "ts", False, DB_DEFAULT),
        ],
    },
    "restocks": {
        "key": ["restock_id"],
        "columns": [
            ("restock_id", "uuid", False, DB_DEFAULT),
            ("operation_id", "uuid", False, None),
            ("idempotency_key", "text", False, None),
            ("store_id", "uuid", False, None),
            ("product_id", "uuid", False, None),
            ("quantity", "int", False, None),
            ("order_id", "uuid", True, None),
            ("return_id", "uuid", True, None),
            ("occurred_at", "ts", False, DB_DEFAULT),
            ("created_at", "ts", False, DB_DEFAULT),
        ],
    },
    "stock_transfers": {
        "key": ["transfer_id"],
        "columns": [
            ("transfer_id", "uuid", False, DB_DEFAULT),
            ("from_node_id", "uuid", False, None),
            ("to_node_id", "uuid", False, None),
            ("product_id", "uuid", False, None),
            ("quantity", "int", False, None),
            ("status", "text", False, "REQUESTED"),
            ("idempotency_key", "text", False, None),
            ("version", "long", False, 1),
            ("requested_at", "ts", False, DB_DEFAULT),
            ("shipped_at", "ts", True, None),
            ("received_at", "ts", True, None),
            ("updated_at", "ts", False, DB_DEFAULT),
        ],
    },
    "sales_orders": {
        "key": ["order_id"],
        "columns": [
            ("order_id", "uuid", False, DB_DEFAULT),
            ("customer_id", "uuid", True, None),
            ("store_id", "uuid", False, None),
            ("status", "enum:PENDING,COMPLETED,CANCELLED", False, "PENDING"),
            ("total_vnd", "money", False, None),
            ("idempotency_key", "text", False, None),
            ("created_at", "ts", False, DB_DEFAULT),
            ("completed_at", "ts", True, None),
            ("cancelled_at", "ts", True, None),
        ],
    },
    "sales_order_items": {
        "key": ["order_item_id"],
        "columns": [
            ("order_item_id", "uuid", False, DB_DEFAULT),
            ("order_id", "uuid", False, None),
            ("product_id", "uuid", False, None),
            ("quantity", "int", False, None),
            ("unit_price_vnd", "money", False, None),
            ("line_total_vnd", "money", False, None),
        ],
    },
    "sales_returns": {
        "key": ["return_id"],
        "columns": [
            ("return_id", "uuid", False, DB_DEFAULT),
            ("order_id", "uuid", False, None),
            ("idempotency_key", "text", False, None),
            ("refund_total_vnd", "money", False, None),
            ("created_at", "ts", False, DB_DEFAULT),
        ],
    },
    "sales_return_items": {
        "key": ["return_item_id"],
        "columns": [
            ("return_item_id", "uuid", False, DB_DEFAULT),
            ("return_id", "uuid", False, None),
            ("order_item_id", "uuid", False, None),
            ("quantity", "int", False, None),
            ("refund_amount_vnd", "money", False, None),
            ("restockable", "bool", False, True),
        ],
    },
}


# --------------------------------------------------------------------------- avro helpers
def _logical_type(kind: str, default: Any) -> dict[str, Any] | str:
    """Return the Avro type (with Connect annotations) for a column kind."""
    if kind in ("uuid", "ts"):
        avro: dict[str, Any] = {"type": "string", "connect.version": 1}
        if default is not None:
            avro["connect.default"] = default
        avro["connect.name"] = (
            "io.debezium.data.Uuid" if kind == "uuid" else "io.debezium.time.ZonedTimestamp"
        )
        return avro
    if kind == "money":  # NUMERIC(14,0), decimal.handling.mode=precise
        return {
            "type": "bytes",
            "scale": 0,
            "precision": 14,
            "connect.version": 1,
            "connect.parameters": {"scale": "0", "connect.decimal.precision": "14"},
            "connect.name": "org.apache.kafka.connect.data.Decimal",
            "logicalType": "decimal",
        }
    if kind.startswith("enum:"):
        avro: dict[str, Any] = {
            "type": "string",
            "connect.version": 1,
            "connect.parameters": {"allowed": kind.removeprefix("enum:")},
            "connect.name": "io.debezium.data.Enum",
        }
        if default is not None:
            avro["connect.default"] = default
        return avro
    base = {"text": "string", "bool": "boolean", "int": "int", "long": "long"}[kind]
    if default is not None:
        return {"type": base, "connect.default": default}
    return base


def _field(name: str, kind: str, nullable: bool, default: Any) -> dict[str, Any]:
    if default == DB_DEFAULT:
        default = DB_DEFAULT_VALUES[kind]
    avro_type = _logical_type(kind, default)
    if nullable:
        return {"name": name, "type": ["null", avro_type], "default": None}
    field: dict[str, Any] = {"name": name, "type": avro_type}
    if default is not None:
        field["default"] = default
    return field


SOURCE_RECORD: dict[str, Any] = {
    "type": "record",
    "name": "Source",
    "namespace": "io.debezium.connector.postgresql",
    "fields": [
        {"name": "version", "type": "string"},
        {"name": "connector", "type": "string"},
        {"name": "name", "type": "string"},
        {"name": "ts_ms", "type": "long"},
        {
            "name": "snapshot",
            "type": [
                {
                    "type": "string",
                    "connect.version": 1,
                    "connect.parameters": {"allowed": "true,last,false,incremental"},
                    "connect.default": "false",
                    "connect.name": "io.debezium.data.Enum",
                },
                "null",
            ],
            "default": "false",
        },
        {"name": "db", "type": "string"},
        {"name": "sequence", "type": ["null", "string"], "default": None},
        {"name": "schema", "type": "string"},
        {"name": "table", "type": "string"},
        {"name": "txId", "type": ["null", "long"], "default": None},
        {"name": "lsn", "type": ["null", "long"], "default": None},
        {"name": "xmin", "type": ["null", "long"], "default": None},
    ],
    "connect.name": "io.debezium.connector.postgresql.Source",
}

TRANSACTION_RECORD: dict[str, Any] = {
    "type": "record",
    "name": "block",
    "namespace": "event",
    "fields": [
        {"name": "id", "type": "string"},
        {"name": "total_order", "type": "long"},
        {"name": "data_collection_order", "type": "long"},
    ],
    "connect.version": 1,
    "connect.name": "event.block",
}


def cdc_key_schema(table: str) -> dict[str, Any]:
    """Structured Avro key (composite for inventory_balances) plus the router's table id."""
    spec = CDC_TABLES[table]
    columns = {c[0]: c for c in spec["columns"]}
    topic = f"{CDC_PREFIX}{table}"
    fields = [_field(*columns[name]) for name in spec["key"]]
    fields.append({"name": KEY_UNIQUENESS_FIELD, "type": "string"})
    return {
        "type": "record",
        "name": "Key",
        "namespace": topic,
        "fields": fields,
        "connect.name": f"{topic}.Key",
    }


def cdc_value_schema(table: str) -> dict[str, Any]:
    """Full Debezium envelope: before, after, source, op, ts_ms, transaction."""
    topic = f"{CDC_PREFIX}{table}"
    value_record = {
        "type": "record",
        "name": "Value",
        "namespace": topic,
        "fields": [_field(*column) for column in CDC_TABLES[table]["columns"]],
        "connect.name": f"{topic}.Value",
    }
    return {
        "type": "record",
        "name": "Envelope",
        "namespace": topic,
        "fields": [
            {"name": "before", "type": ["null", value_record], "default": None},
            {"name": "after", "type": ["null", f"{topic}.Value"], "default": None},
            {"name": "source", "type": SOURCE_RECORD},
            {"name": "op", "type": "string"},
            {"name": "ts_ms", "type": ["null", "long"], "default": None},
            {"name": "transaction", "type": ["null", TRANSACTION_RECORD], "default": None},
        ],
        "connect.version": 1,
        "connect.name": f"{topic}.Envelope",
    }


# --------------------------------------------------------------------------- registry plan
@dataclass(frozen=True)
class Contract:
    subject: str
    schema_type: str  # AVRO | JSON
    schema: dict[str, Any]

    @property
    def topic(self) -> str:
        return self.subject.rsplit("-", 1)[0]

    @property
    def filename(self) -> str:
        return f"{self.subject}.{'avsc' if self.schema_type == 'AVRO' else 'schema.json'}"


def _json_schema(title: str, description: str, properties: dict[str, Any], required: list[str]) -> dict[str, Any]:
    return {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": title,
        "description": description,
        "type": "object",
        "properties": properties,
        "required": required,
        "additionalProperties": True,
    }


def build_contracts() -> list[Contract]:
    contracts: list[Contract] = []
    for table in CDC_TABLES:
        topic = f"{CDC_PREFIX}{table}"
        contracts.append(Contract(f"{topic}-key", "AVRO", cdc_key_schema(table)))
        contracts.append(Contract(f"{topic}-value", "AVRO", cdc_value_schema(table)))

    heartbeat = "__debezium-heartbeat.retailsync"
    contracts.append(
        Contract(
            f"{heartbeat}-key",
            "AVRO",
            {
                "type": "record",
                "name": "ServerNameKey",
                "namespace": "io.debezium.connector.common",
                "fields": [{"name": "serverName", "type": "string"}],
                "connect.version": 1,
                "connect.name": "io.debezium.connector.common.ServerNameKey",
            },
        )
    )
    contracts.append(
        Contract(
            f"{heartbeat}-value",
            "AVRO",
            {
                "type": "record",
                "name": "Heartbeat",
                "namespace": "io.debezium.connector.common",
                "fields": [{"name": "ts_ms", "type": "long"}],
                "connect.version": 1,
                "connect.name": "io.debezium.connector.common.Heartbeat",
            },
        )
    )

    contracts.append(
        Contract(
            "retailsync.connect-configs-value",
            "JSON",
            _json_schema(
                "ConnectConfigRecord",
                "Kafka Connect config-storage record. Connector and task entries carry "
                "'properties'; commit markers carry 'tasks'; target-state entries carry 'state'. "
                "Written by Connect's internal schemaless JsonConverter, so documentation only.",
                {
                    "properties": {"type": "object", "additionalProperties": {"type": ["string", "null"]}},
                    "tasks": {"type": "integer", "minimum": 0},
                    "state": {"type": "string"},
                },
                [],
            ),
        )
    )
    contracts.append(
        Contract(
            "retailsync.connect-offsets-value",
            "JSON",
            _json_schema(
                "ConnectSourceOffset",
                "Source-connector offset map. Debezium PostgreSQL stores values such as "
                "lsn, txId and ts_usec. Written by Connect's internal JsonConverter, so "
                "documentation only.",
                {
                    "lsn": {"type": ["integer", "null"]},
                    "txId": {"type": ["integer", "null"]},
                    "ts_usec": {"type": ["integer", "null"]},
                },
                [],
            ),
        )
    )
    contracts.append(
        Contract(
            "retailsync.connect-status-value",
            "JSON",
            _json_schema(
                "ConnectStatusRecord",
                "Connector or task status record. Written by Connect's internal JsonConverter, "
                "so documentation only.",
                {
                    "state": {"type": "string"},
                    "trace": {"type": ["string", "null"]},
                    "worker_id": {"type": "string"},
                    "generation": {"type": "integer"},
                },
                ["state", "worker_id", "generation"],
            ),
        )
    )
    contracts.append(
        Contract(
            "retailsync.python-smoke-key",
            "JSON",
            {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "SmokeEventKey",
                "description": "UUID of the smoke-test event, UTF-8 encoded by scripts/kafka_smoke.py.",
                "type": "string",
                "format": "uuid",
            },
        )
    )
    contracts.append(
        Contract(
            "retailsync.python-smoke-value",
            "JSON",
            {
                "$schema": "http://json-schema.org/draft-07/schema#",
                "title": "SmokeEvent",
                "description": "Event produced by scripts/kafka_smoke.py.",
                "type": "object",
                "properties": {
                    "event_id": {"type": "string", "format": "uuid"},
                    "event_type": {"type": "string"},
                    "occurred_at_epoch_ms": {"type": "integer", "minimum": 0},
                },
                "required": ["event_id", "event_type", "occurred_at_epoch_ms"],
                "additionalProperties": False,
            },
        )
    )
    return contracts


def topics_covered(contracts: list[Contract]) -> set[str]:
    return {c.topic for c in contracts}


# --------------------------------------------------------------------------- commands
def export_files(contracts: list[Contract]) -> None:
    SCHEMA_DIR.mkdir(parents=True, exist_ok=True)
    for contract in contracts:
        path = SCHEMA_DIR / contract.filename
        path.write_text(json.dumps(contract.schema, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {len(contracts)} schema files to {SCHEMA_DIR}")


def load_settings() -> tuple[str, tuple[str, str]]:
    values: dict[str, str | None] = {}
    env_file = ROOT / "infrastructure" / ".env"
    if env_file.exists():
        from dotenv import dotenv_values

        values.update(dotenv_values(env_file))
    for name in ("SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET"):
        values[name] = os.environ.get(name) or values.get(name)
    missing = [n for n in ("SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET") if not values.get(n)]
    if missing:
        raise SystemExit(f"Missing required settings: {', '.join(missing)}")
    url = str(values["SCHEMA_REGISTRY_URL"]).rstrip("/")
    if not url.startswith("https://"):
        raise SystemExit("SCHEMA_REGISTRY_URL must use https://")
    return url, (str(values["SCHEMA_REGISTRY_API_KEY"]), str(values["SCHEMA_REGISTRY_API_SECRET"]))


def _delete_subject(session: Any, subject_url: str) -> None:
    for permanent in ("false", "true"):
        resp = session.delete(subject_url, params={"permanent": permanent}, timeout=REQUEST_TIMEOUT_SECONDS)
        resp.raise_for_status()


def register(contracts: list[Contract], dry_run: bool, replace_mismatched: bool,
              replace_incompatible: bool = False) -> int:
    import requests

    url, auth = load_settings()
    session = requests.Session()
    session.auth = auth
    session.headers.update({"Content-Type": "application/vnd.schemaregistry.v1+json"})
    failures = 0

    for contract in contracts:
        subject_url = f"{url}/subjects/{contract.subject}"
        existing = session.get(f"{subject_url}/versions/latest", timeout=REQUEST_TIMEOUT_SECONDS)
        if existing.status_code == 200:
            existing_type = existing.json().get("schemaType", "AVRO")
            if existing_type != contract.schema_type:
                if not replace_mismatched:
                    print(f"CONFLICT {contract.subject}: registry holds {existing_type}, expected "
                          f"{contract.schema_type}; rerun with --replace-mismatched")
                    failures += 1
                    continue
                if dry_run:
                    print(f"WOULD REPLACE {contract.subject}: {existing_type} -> {contract.schema_type}")
                else:
                    _delete_subject(session, subject_url)
                    print(f"REPLACED {contract.subject}: removed {existing_type} placeholder")
        elif existing.status_code != 404:
            print(f"ERROR {contract.subject}: lookup returned HTTP {existing.status_code}")
            failures += 1
            continue

        payload = {"schemaType": contract.schema_type, "schema": json.dumps(contract.schema)}
        if dry_run:
            if existing.status_code == 200:
                check = session.post(f"{url}/compatibility/subjects/{contract.subject}/versions/latest",
                                     json=payload, timeout=REQUEST_TIMEOUT_SECONDS)
                if check.ok and not check.json().get("is_compatible", True):
                    print(f"WOULD REPLACE {contract.subject}: existing schema is not compatible")
                    continue
            print(f"WOULD REGISTER {contract.subject} ({contract.schema_type})")
            continue
        response = session.post(f"{subject_url}/versions", json=payload, timeout=REQUEST_TIMEOUT_SECONDS)
        if response.status_code == 409 and replace_incompatible:
            _delete_subject(session, subject_url)
            print(f"REPLACED {contract.subject}: removed incompatible schema")
            response = session.post(f"{subject_url}/versions", json=payload, timeout=REQUEST_TIMEOUT_SECONDS)
        if response.ok and replace_incompatible:
            # The registry deduplicates by content: re-posting an older schema returns its old
            # id without making it the latest version. Confirm latest is what we asked for.
            latest = session.get(f"{subject_url}/versions/latest", timeout=REQUEST_TIMEOUT_SECONDS)
            if latest.ok and latest.json()["id"] != response.json()["id"]:
                _delete_subject(session, subject_url)
                print(f"REPLACED {contract.subject}: latest version was not the desired schema")
                response = session.post(f"{subject_url}/versions", json=payload, timeout=REQUEST_TIMEOUT_SECONDS)
        if response.ok:
            print(f"OK {contract.subject} ({contract.schema_type}) id={response.json()['id']}")
        else:
            print(f"ERROR {contract.subject}: HTTP {response.status_code} {response.text[:300]}")
            failures += 1
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("export", help="write schema files to confluent/schemas/")
    reg = sub.add_parser("register", help="register schemas in Schema Registry")
    reg.add_argument("--dry-run", action="store_true")
    reg.add_argument("--replace-mismatched", action="store_true",
                     help="delete an existing subject whose schema type differs (e.g. the stores placeholder)")
    reg.add_argument("--replace-incompatible", action="store_true",
                     help="delete and re-register a subject when the new schema is not BACKWARD compatible")
    args = parser.parse_args()

    contracts = build_contracts()
    if args.command == "export":
        export_files(contracts)
        return 0
    failures = register(contracts, args.dry_run, args.replace_mismatched, args.replace_incompatible)
    print(f"{len(contracts)} subjects across {len(topics_covered(contracts))} topics; failures={failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
