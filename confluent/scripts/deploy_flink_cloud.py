#!/usr/bin/env python3
"""Deploy the RetailSync Flink jobs (confluent/flink-cloud/*.sql) to Confluent Cloud for Apache Flink.

This is the explicit Cloud profile described in docs/confluent-cloud-setup.md. It is not part of
the local lifecycle scripts (infrastructure/scripts/*.sh), which never call Confluent Cloud APIs.
It reuses FlinkStatementsClient from flink_client.py and the Flink credentials in the root .env
(FLINK_API_KEY, FLINK_API_SECRET, CONFLUENT_ORG_ID, CONFLUENT_ENVIRONMENT_ID,
CONFLUENT_CLUSTER_NAME, CONFLUENT_FLINK_COMPUTE_POOL_ID). Secrets are never printed.

Each file holds CREATE TABLE statements followed by one INSERT. DDL runs to COMPLETED; the INSERT
becomes a long-running statement named retailsync-<file-stem> that Stream Lineage links to its
input and output topics.

Usage:
    python confluent/scripts/deploy_flink_cloud.py deploy  [--only FILE] [--recreate-tables]
    python confluent/scripts/deploy_flink_cloud.py status
    python confluent/scripts/deploy_flink_cloud.py delete  [--only FILE]
    python confluent/scripts/deploy_flink_cloud.py deploy --dry-run
"""
from __future__ import annotations

import argparse
import re
import sys
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FLINK_DIR = ROOT / "confluent" / "flink-cloud"
sys.path.insert(0, str(Path(__file__).resolve().parent))

import flink_client as cloud  # noqa: E402  (loads the root .env)

STATEMENT_PREFIX = "retailsync-"
DDL_TIMEOUT_SECONDS = 180
JOB_TIMEOUT_SECONDS = 300


def split_statements(sql: str) -> list[str]:
    """Split on ';' after dropping line comments. The SQL files contain no ';' inside literals."""
    body = "\n".join(re.sub(r"--.*$", "", line) for line in sql.splitlines())
    return [part.strip() for part in body.split(";") if part.strip()]


def job_name(path: Path) -> str:
    return STATEMENT_PREFIX + path.stem.split("_", 1)[1].replace("_", "-")


def output_tables(statements: list[str]) -> list[str]:
    return [m.group(1) for s in statements if (m := re.match(r"CREATE TABLE IF NOT EXISTS `([^`]+)`", s))]


def run_ddl(client: "cloud.FlinkStatementsClient", sql: str, label: str) -> None:
    name = f"{STATEMENT_PREFIX}ddl-{uuid.uuid4().hex[:12]}"
    print(f"  {label}")
    client.submit_statement(name, sql)
    client.wait_for_phase(name, "COMPLETED", DDL_TIMEOUT_SECONDS)


def delete_statement(client: "cloud.FlinkStatementsClient", name: str) -> bool:
    if client.get_statement(name, allow_missing=True) is None:
        return False
    client._request("DELETE", f"{client.statements_url}/{name}")
    return True


def deploy(client: "cloud.FlinkStatementsClient", files: list[Path], recreate: bool, dry_run: bool) -> None:
    for path in files:
        statements = split_statements(path.read_text(encoding="utf-8"))
        job = statements[-1]
        if not job.upper().startswith("INSERT INTO"):
            raise SystemExit(f"{path.name}: the last statement must be an INSERT")
        name = job_name(path)
        print(f"{path.name} -> statement {name}")
        if dry_run:
            for tbl in output_tables(statements):
                print(f"  would ensure table {tbl}{' (drop and recreate)' if recreate else ''}")
            print("  would submit INSERT")
            continue
        existing = client.get_statement(name, allow_missing=True)
        if existing and existing["status"]["phase"] == "RUNNING" and not recreate:
            print("  already RUNNING; nothing to do")
            continue
        if existing:
            delete_statement(client, name)
        for table in output_tables(statements):
            if recreate:
                run_ddl(client, f"DROP TABLE IF EXISTS `{table}`", f"drop {table}")
        for ddl in statements[:-1]:
            run_ddl(client, ddl, "ensure " + ", ".join(output_tables([ddl])))
        client.submit_statement(name, job)
        client.wait_for_phase(name, "RUNNING", JOB_TIMEOUT_SECONDS)


def status(client: "cloud.FlinkStatementsClient") -> int:
    data = client._request("GET", client.statements_url, params={"page_size": 100}).json()["data"]
    jobs = [s for s in data if s["name"].startswith(STATEMENT_PREFIX) and "-ddl-" not in s["name"]]
    for s in sorted(jobs, key=lambda x: x["name"]):
        print(f'{s["name"]:<45} {s["status"]["phase"]:<10} {(s["status"].get("detail") or "")[:90]}')
    print(f"{len(jobs)} RetailSync Flink statements")
    return 0 if jobs and all(s["status"]["phase"] == "RUNNING" for s in jobs) else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=["deploy", "status", "delete"])
    parser.add_argument("--only", action="append", default=[], help="Limit to this SQL file (repeatable).")
    parser.add_argument("--recreate-tables", action="store_true",
                        help="Drop and recreate the output tables. This deletes their topics and subjects.")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    files = sorted(FLINK_DIR.glob("[0-9][0-9]_*.sql"))
    if args.only:
        files = [p for p in files if p.name in args.only]
    if not files:
        raise SystemExit(f"No Flink SQL found in {FLINK_DIR}")
    try:
        client = cloud.FlinkStatementsClient(cloud.FlinkConfig.from_environment())
        if args.action == "status":
            return status(client)
        if args.action == "delete":
            for path in files:
                print(f"{job_name(path)}: {'deleted' if delete_statement(client, job_name(path)) else 'not found'}")
            return 0
        deploy(client, files, args.recreate_tables, args.dry_run)
        return status(client) if not args.dry_run else 0
    except cloud.FlinkApiError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
