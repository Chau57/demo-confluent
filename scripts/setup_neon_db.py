#!/usr/bin/env python3
"""
setup_neon_db.py — Provision RetailSync databases on Neon (or any cloud Postgres).

Usage:
  python scripts/setup_neon_db.py --help
  python scripts/setup_neon_db.py source   --conn "postgresql://user:pass@host/dbname?sslmode=require"
  python scripts/setup_neon_db.py target   --conn "postgresql://user:pass@host/dbname?sslmode=require"
  python scripts/setup_neon_db.py both     --source-conn "..." --target-conn "..."
  python scripts/setup_neon_db.py verify   --source-conn "..." --target-conn "..."
  python scripts/setup_neon_db.py env      --source-conn "..." --target-conn "..."

Commands:
  source   Apply schema + replication user to the SOURCE database.
  target   Apply schema + write user to the TARGET database.
  both     Run source then target in one shot.
  verify   Check that both databases are ready (tables, users, publications, wal_level).
  env      Print the root .env lines (Neon hosts, URLs) to paste into your config file.

If --source-conn / --target-conn are not given, the script uses NEON_SOURCE_CONN / NEON_TARGET_CONN,
then falls back to SOURCE_DB_URL / DATABASE_URL_UNPOOLED from the environment or the root .env.

Required env vars for creating the application users:
  DEBEZIUM_PASS           — password for debezium_user on the source DB
  CDC_CONFLUENT_WRITER_PASS — password for cdc_confluent_writer on the target DB
"""

import argparse
import os
import re
import sys
import textwrap
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------------------
# Dependency check
# ---------------------------------------------------------------------------
try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    sys.exit(
        "psycopg2 not found.\n"
        "Install it with:  pip install psycopg2-binary"
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _connect(conn_str: str, autocommit: bool = False):
    """Return a psycopg2 connection. Forces sslmode=require when missing."""
    if "sslmode=" not in conn_str:
        sep = "&" if "?" in conn_str else "?"
        conn_str = f"{conn_str}{sep}sslmode=require"
    conn = psycopg2.connect(conn_str)
    conn.autocommit = autocommit
    return conn


def _run_sql(conn, sql: str, label: str = ""):
    """Execute a SQL block; print each statement label."""
    with conn.cursor() as cur:
        cur.execute(sql)
    if label:
        print(f"  ✓ {label}")


def _split_statements(sql: str) -> list[str]:
    """Split on ';' but not inside $tag$ ... $tag$ dollar-quoted blocks (e.g. DO $$ ... $$)."""
    parts, buf, pos, tag = [], [], 0, None
    tag_re = re.compile(r"\$[A-Za-z_]*\$")
    while pos < len(sql):
        if tag:
            end = sql.find(tag, pos)
            if end == -1:
                buf.append(sql[pos:])
                break
            buf.append(sql[pos:end + len(tag)])
            pos, tag = end + len(tag), None
            continue
        m_tag, semi = tag_re.search(sql, pos), sql.find(";", pos)
        if m_tag and (semi == -1 or m_tag.start() < semi):
            buf.append(sql[pos:m_tag.end()])
            pos, tag = m_tag.end(), m_tag.group(0)
        elif semi == -1:
            buf.append(sql[pos:])
            break
        else:
            buf.append(sql[pos:semi])
            parts.append("".join(buf))
            buf, pos = [], semi + 1
    parts.append("".join(buf))
    return parts


def _run_file(conn, path: Path, vars_: dict | None = None):
    """
    Execute a .sql file, substituting psql \\if / \\quit meta-commands and
    :variable references so we can run them without psql binary.
    """
    sql = path.read_text(encoding="utf-8")

    # Strip psql meta-commands (\if, \else, \endif, \echo, \quit, \gexec hints)
    sql = re.sub(r"\\if\b.*", "", sql)
    sql = re.sub(r"\\else\b.*", "", sql)
    sql = re.sub(r"\\endif\b.*", "", sql)
    sql = re.sub(r"\\echo\b.*", "", sql)
    sql = re.sub(r"\\quit\b.*", "", sql)

    # psql's \gexec runs every value returned by the preceding SELECT as SQL.
    # Mark those statements so they can be simulated below.
    sql = re.sub(r"\s*\\gexec\b", " /*GEXEC*/;", sql)

    # Substitute :variable references (psql -v style). Single quotes are doubled
    # so a password containing ' stays a valid SQL literal.
    if vars_:
        for k, v in vars_.items():
            literal = "'" + str(v).replace("'", "''") + "'"
            sql = sql.replace(f":'{k}'", literal)
            sql = sql.replace(f":{k}", literal)

    # Drop `--` line comments first so a ';' inside a comment cannot split a statement
    sql = re.sub(r"--[^\n]*", "", sql)

    statements = [s.strip() for s in _split_statements(sql) if s.strip()]

    # Autocommit: a tolerated "already exists" error must not roll back the
    # statements that already succeeded.
    previous_autocommit = conn.autocommit
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            for stmt in statements:
                is_gexec = "/*GEXEC*/" in stmt
                stmt = stmt.replace("/*GEXEC*/", "").strip()
                try:
                    cur.execute(stmt)
                    if is_gexec:
                        for (generated,) in cur.fetchall():
                            cur.execute(generated)
                except Exception as exc:
                    # Tolerate re-runs of statements that are not idempotent in SQL.
                    msg = str(exc).lower()
                    if not any(x in msg for x in ("already exists", "duplicate")):
                        raise RuntimeError(f"SQL failed:\n{stmt[:200]}\n\nError: {exc}") from exc
    finally:
        conn.autocommit = previous_autocommit


def _read_env(path: Path) -> dict:
    env = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        env[k.strip()] = v.strip()
    return env


def _require_env(name: str) -> str:
    val = os.environ.get(name) or _read_env(ROOT / ".env").get(name)
    if not val:
        sys.exit(f"ERROR: {name} is not set.\nSet it in .env or export it before running this script.")
    return val


# ---------------------------------------------------------------------------
# Source DB setup
# ---------------------------------------------------------------------------

SOURCE_MIGRATIONS = [
    ROOT / "db" / "migrations" / "001_schema.sql",
    ROOT / "db" / "migrations" / "005_stock_transfers.sql",
    ROOT / "db" / "migrations" / "007_customer_order_statuses.sql",
    ROOT / "db" / "migrations" / "008_order_status_constraint.sql",
]


def setup_source(conn_str: str):
    debezium_pass = _require_env("DEBEZIUM_PASS")

    print("\n── Source database ──────────────────────────────────────────")
    print(f"  Connecting to: {_redact(conn_str)}")
    conn = _connect(conn_str)

    # 1. Apply schema migrations
    print("\n  Applying schema migrations...")
    for mig in SOURCE_MIGRATIONS:
        if not mig.exists():
            print(f"  ⚠  Skipping missing file: {mig.name}")
            continue
        _run_file(conn, mig)
        print(f"  ✓ {mig.name}")

    # 2. Create debezium user + publications
    print("\n  Setting up replication user and publications...")
    repl_sql = ROOT / "confluent" / "01_source_replication_user.sql"
    if repl_sql.exists():
        _run_file(conn, repl_sql, vars_={"debezium_pass": debezium_pass})
        print(f"  ✓ {repl_sql.name}")
    else:
        print(f"  ⚠  {repl_sql} not found — skipping user/publication setup")

    conn.close()
    print("\n  ✅ Source database ready.")


# ---------------------------------------------------------------------------
# Target DB setup
# ---------------------------------------------------------------------------

TARGET_MIGRATIONS = [
    ROOT / "db" / "migrations" / "001_schema.sql",
    ROOT / "db" / "migrations" / "002_target_replicated_at.sql",
    ROOT / "db" / "migrations" / "004_serving_schema.sql",
    ROOT / "db" / "migrations" / "005_stock_transfers.sql",
    ROOT / "db" / "migrations" / "006_target_enum_casts.sql",
    ROOT / "db" / "migrations" / "007_customer_order_statuses.sql",
    ROOT / "db" / "migrations" / "008_order_status_constraint.sql",
]


def setup_target(conn_str: str):
    cdc_pass = _require_env("CDC_CONFLUENT_WRITER_PASS")

    print("\n── Target database ──────────────────────────────────────────")
    print(f"  Connecting to: {_redact(conn_str)}")
    conn = _connect(conn_str)

    # 1. Apply schema migrations
    print("\n  Applying schema migrations...")
    for mig in TARGET_MIGRATIONS:
        if not mig.exists():
            print(f"  ⚠  Skipping missing file: {mig.name}")
            continue
        _run_file(conn, mig)
        print(f"  ✓ {mig.name}")

    # 2. Create cdc_confluent_writer user
    print("\n  Setting up write user...")
    write_sql = ROOT / "confluent" / "02_target_write_user.sql"
    if write_sql.exists():
        _run_file(conn, write_sql, vars_={"cdc_pass": cdc_pass})
        print(f"  ✓ {write_sql.name}")
    else:
        print(f"  ⚠  {write_sql} not found — skipping user setup")

    conn.close()
    print("\n  ✅ Target database ready.")


# ---------------------------------------------------------------------------
# Verify
# ---------------------------------------------------------------------------

def verify(source_conn: str, target_conn: str):
    print("\n── Verification ─────────────────────────────────────────────")

    # --- Source ---
    print(f"\n  Source: {_redact(source_conn)}")
    conn = _connect(source_conn)
    with conn.cursor() as cur:
        cur.execute("SHOW wal_level;")
        wal = cur.fetchone()[0]
        icon = "✅" if wal == "logical" else "❌"
        print(f"  {icon} wal_level = {wal}  (must be 'logical' for CDC)")

        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = 'debezium_user';")
        user_ok = cur.fetchone() is not None
        print(f"  {'✅' if user_ok else '❌'} debezium_user role exists")

        cur.execute("SELECT pubname FROM pg_publication WHERE pubname IN ('retailsync_ref_pub','retailsync_txn_pub');")
        pubs = {r[0] for r in cur.fetchall()}
        for pub in ("retailsync_ref_pub", "retailsync_txn_pub"):
            icon = "✅" if pub in pubs else "❌"
            print(f"  {icon} publication {pub}")

        expected_src_tables = [
            "categories", "products", "stores", "customers",
            "inventory_balances", "restocks", "stock_transfers",
            "sales_orders", "sales_order_items", "sales_returns", "sales_return_items",
        ]
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename = ANY(%s);",
            (expected_src_tables,),
        )
        found = {r[0] for r in cur.fetchall()}
        missing = set(expected_src_tables) - found
        if missing:
            print(f"  ❌ Missing source tables: {', '.join(sorted(missing))}")
        else:
            print(f"  ✅ All {len(expected_src_tables)} source tables present")
    conn.close()

    # --- Target ---
    print(f"\n  Target: {_redact(target_conn)}")
    conn = _connect(target_conn)
    with conn.cursor() as cur:
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname = 'cdc_confluent_writer';")
        user_ok = cur.fetchone() is not None
        print(f"  {'✅' if user_ok else '❌'} cdc_confluent_writer role exists")

        expected_tgt_tables = [
            "categories", "products", "stores", "customers",
            "inventory_balances", "restocks", "stock_transfers",
            "sales_orders", "sales_order_items", "sales_returns", "sales_return_items",
            "inventory_availability", "low_stock_alerts",
        ]
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename = ANY(%s);",
            (expected_tgt_tables,),
        )
        found = {r[0] for r in cur.fetchall()}
        missing = set(expected_tgt_tables) - found
        if missing:
            print(f"  ❌ Missing target tables: {', '.join(sorted(missing))}")
        else:
            print(f"  ✅ All {len(expected_tgt_tables)} target tables present")

        cur.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_name='inventory_balances' AND column_name='replicated_at';"
        )
        col_ok = cur.fetchone() is not None
        print(f"  {'✅' if col_ok else '❌'} inventory_balances.replicated_at column exists")
    conn.close()

    print()


# ---------------------------------------------------------------------------
# Print env snippets
# ---------------------------------------------------------------------------

def print_env_snippets(source_conn: str, target_conn: str):
    src = urlparse(source_conn)
    tgt = urlparse(target_conn)

    src_asyncpg = source_conn.replace("postgresql://", "postgresql+asyncpg://").replace("postgres://", "postgresql+asyncpg://")

    src_host = src.hostname or "YOUR_NEON_SOURCE_HOST"
    src_port = src.port or 5432
    tgt_host = tgt.hostname or "YOUR_NEON_TARGET_HOST"
    tgt_port = tgt.port or 5432
    src_db = src.path.lstrip("/") or "neondb"
    tgt_db = tgt.path.lstrip("/") or "neondb"

    print("\n" + "=" * 60)
    print("  Paste these lines into the root .env (see .env.example)")
    print("=" * 60)

    # DATABASE_URL_UNPOOLED must be the direct (non-pooler) endpoint of the target project.
    print(textwrap.dedent(f"""
    SOURCE_DB_URL={src_asyncpg}
    SOURCE_DB_NAME={src_db}
    SOURCE_DB_PUBLIC_HOST={src_host}
    SOURCE_DB_PUBLIC_PORT={src_port}
    DATABASE_URL_UNPOOLED={target_conn}
    TARGET_DB_NAME={tgt_db}
    TARGET_DB_PUBLIC_HOST={tgt_host}
    TARGET_DB_PUBLIC_PORT={tgt_port}
    DB_SSLMODE=require
    """))

    print(textwrap.dedent("""
    Next steps (see specs/006-neon-confluent-cloud-runbook.md):
      1. Set DEBEZIUM_PASS and CDC_CONFLUENT_WRITER_PASS in .env, then run:
           python scripts/setup_neon_db.py both
      2. Deploy the managed connectors:
           python confluent/scripts/deploy_managed_connectors.py deploy
    """))

# ---------------------------------------------------------------------------
# Utility
# ---------------------------------------------------------------------------

def _redact(conn_str: str) -> str:
    """Hide the password in a connection string for display."""
    return re.sub(r"(://[^:]+:)[^@]+(@)", r"\1***\2", conn_str)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _default_conn(explicit_name: str, env_name: str) -> str | None:
    """NEON_*_CONN wins; otherwise reuse the backend URL from the environment or root .env."""
    value = os.environ.get(explicit_name) or os.environ.get(env_name) or _read_env(ROOT / ".env").get(env_name)
    return value.replace("postgresql+asyncpg://", "postgresql://") if value else None


def main():
    parser = argparse.ArgumentParser(
        description="Provision RetailSync databases on Neon or any cloud Postgres.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=textwrap.dedent("""
        Examples:
          # Setup both databases in one command
          python scripts/setup_neon_db.py both \\
            --source-conn "postgresql://user:pass@ep-xxx.neon.tech/retail_source?sslmode=require" \\
            --target-conn "postgresql://user:pass@ep-yyy.neon.tech/retail_confluent_target?sslmode=require"

          # Read connection strings from environment variables
          export NEON_SOURCE_CONN="postgresql://..."
          export NEON_TARGET_CONN="postgresql://..."
          python scripts/setup_neon_db.py both

          # Verify only (no changes)
          python scripts/setup_neon_db.py verify \\
            --source-conn "..." --target-conn "..."

          # Print the .env snippets to copy into config files
          python scripts/setup_neon_db.py env \\
            --source-conn "..." --target-conn "..."
        """),
    )
    parser.add_argument(
        "command",
        choices=["source", "target", "both", "verify", "env"],
        help="What to do",
    )
    parser.add_argument("--source-conn", default=_default_conn("NEON_SOURCE_CONN", "SOURCE_DB_URL"), help="Source DB connection string")
    parser.add_argument("--target-conn", default=_default_conn("NEON_TARGET_CONN", "DATABASE_URL_UNPOOLED"), help="Target DB connection string")
    # Shorthand for single-db commands
    parser.add_argument("--conn", help="Connection string (alias for --source-conn when command=source, --target-conn when command=target)")

    args = parser.parse_args()

    # Resolve --conn shorthand
    if args.conn:
        if args.command == "source":
            args.source_conn = args.conn
        elif args.command == "target":
            args.target_conn = args.conn

    if args.command == "source":
        if not args.source_conn:
            parser.error("--source-conn (or NEON_SOURCE_CONN env var) is required for 'source'")
        setup_source(args.source_conn)

    elif args.command == "target":
        if not args.target_conn:
            parser.error("--target-conn (or NEON_TARGET_CONN env var) is required for 'target'")
        setup_target(args.target_conn)

    elif args.command == "both":
        if not args.source_conn:
            parser.error("--source-conn (or NEON_SOURCE_CONN env var) is required for 'both'")
        if not args.target_conn:
            parser.error("--target-conn (or NEON_TARGET_CONN env var) is required for 'both'")
        setup_source(args.source_conn)
        setup_target(args.target_conn)

    elif args.command == "verify":
        if not args.source_conn or not args.target_conn:
            parser.error("Both --source-conn and --target-conn are required for 'verify'")
        verify(args.source_conn, args.target_conn)

    elif args.command == "env":
        if not args.source_conn or not args.target_conn:
            parser.error("Both --source-conn and --target-conn are required for 'env'")
        print_env_snippets(args.source_conn, args.target_conn)


if __name__ == "__main__":
    main()
