"""Offline checks for scripts/setup_neon_db.py: psql meta-command emulation (no database needed)."""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
_spec = importlib.util.spec_from_file_location("setup_neon_db", ROOT / "scripts" / "setup_neon_db.py")
setup_neon_db = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = setup_neon_db
_spec.loader.exec_module(setup_neon_db)


class FakeCursor:
    def __init__(self, log: list[str]):
        self.log = log
        self.rows: list[tuple] = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, stmt: str):
        self.log.append(stmt)
        # A generating SELECT (psql \gexec) returns the SQL to run next.
        self.rows = [("CREATE ROLE generated_role",)] if stmt.startswith("SELECT format(") else []

    def fetchall(self):
        return self.rows


class FakeConn:
    def __init__(self):
        self.log: list[str] = []
        self.autocommit = False

    def cursor(self):
        return FakeCursor(self.log)


def test_gexec_runs_generated_sql_and_substitutes_variables() -> None:
    conn = FakeConn()
    setup_neon_db._run_file(
        conn, ROOT / "confluent" / "01_source_replication_user.sql", vars_={"debezium_pass": "it's"}
    )
    assert "CREATE ROLE generated_role" in conn.log
    assert any("'it''s'" in s for s in conn.log), "password literal must escape single quotes"
    assert not any("\\gexec" in s or "/*GEXEC*/" in s for s in conn.log)
    assert any(s.startswith("DO $$") and "current_database()" in s for s in conn.log)
    assert conn.autocommit is False, "autocommit must be restored"


def test_split_statements_keeps_dollar_quoted_blocks_whole() -> None:
    parts = setup_neon_db._split_statements("DO $$ BEGIN PERFORM 1; END $$; SELECT 2;")
    assert [p.strip() for p in parts if p.strip()] == ["DO $$ BEGIN PERFORM 1; END $$", "SELECT 2"]
