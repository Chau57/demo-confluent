# Neon database setup

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

How the two RetailSync databases are provisioned on [Neon](https://neon.tech). This is phases 1-2
of [`specs/006-neon-confluent-cloud-runbook.md`](../specs/006-neon-confluent-cloud-runbook.md);
the runbook is authoritative if the two ever differ.

| Database | Role in the system |
|---|---|
| **Source** (Neon project 1) | FastAPI writes here; Debezium reads its WAL |
| **Target** (Neon project 2) | Managed sinks write here; FastAPI reads replicated and derived data from it |

## 1. Create the projects

1. Sign in at <https://console.neon.tech> and create **two projects** (AWS `ap-southeast-1`, database
   `neondb`).
2. In the **source** project open *Settings, Logical Replication* and enable it. This sets
   `wal_level=logical` and restarts compute.
3. For each project copy the **direct** connection string (host without `-pooler`). Replication
   slots and DDL do not work through PgBouncer.

Managed Confluent connectors connect from the internet, so both hosts must be publicly reachable
with TLS; Neon is by default.

## 2. Fill `.env`

```powershell
Copy-Item .env.example .env
```

Keys used by the code (placeholders only; never commit real values):

```dotenv
SOURCE_DB_URL=postgresql+asyncpg://<owner>:<password>@<source-host>/neondb?sslmode=require
SOURCE_DB_NAME=neondb
SOURCE_DB_PUBLIC_HOST=<source-host>
SOURCE_DB_PUBLIC_PORT=5432

DATABASE_URL_UNPOOLED=postgresql://<owner>:<password>@<target-host>/neondb?sslmode=require
TARGET_DB_NAME=neondb
TARGET_DB_PUBLIC_HOST=<target-host>
TARGET_DB_PUBLIC_PORT=5432
DB_SSLMODE=require

DEBEZIUM_PASS=<strong random password for role debezium_user>
CDC_CONFLUENT_WRITER_PASS=<strong random password for role cdc_confluent_writer>
```

`scripts/setup_neon_db.py` reads `SOURCE_DB_URL` and `DATABASE_URL_UNPOOLED` from `.env`
automatically (`NEON_SOURCE_CONN` / `NEON_TARGET_CONN` or `--source-conn` / `--target-conn` override them).
`python scripts/setup_neon_db.py env` prints a ready-made snippet from two connection strings.

## 3. Provision

```powershell
$env:PYTHONIOENCODING = 'utf-8'
.\.venv\Scripts\python.exe scripts/setup_neon_db.py both
.\.venv\Scripts\python.exe -m alembic upgrade head      # source only
.\.venv\Scripts\python.exe db/seeds/seed.py             # source only
.\.venv\Scripts\python.exe scripts/setup_neon_db.py verify
```

What `both` applies (every file is idempotent):

| Step | Source | Target |
|---|---|---|
| Schema | `001_schema.sql`, `005_stock_transfers.sql` | `001_schema.sql`, `002_target_replicated_at.sql`, `004_serving_schema.sql`, `005_stock_transfers.sql`, `006_target_enum_casts.sql` |
| Application role | `debezium_user` with `REPLICATION`, `SELECT` on the 11 CDC tables | `cdc_confluent_writer` with DML on the 11 tables plus the 2 serving tables |
| Publications | `retailsync_ref_pub`, `retailsync_txn_pub` | none |
| `REPLICA IDENTITY FULL` | `inventory_balances`, `products`, `sales_orders`, `sales_returns`, `stores` | none |

The source schema is also tracked by Alembic (`alembic upgrade head` records `20261105_04`, a no-op
for tables that already exist). The target has no `alembic_version`; do not run Alembic on it.
The roles are created by the `\gexec` blocks in `confluent/01_source_replication_user.sql` and
`confluent/02_target_write_user.sql`, which `setup_neon_db.py` emulates.

## 4. Expected `verify` output

```text
  OK wal_level = logical
  OK debezium_user role exists
  OK publication retailsync_ref_pub
  OK publication retailsync_txn_pub
  OK All 11 source tables present
  OK cdc_confluent_writer role exists
  OK All 13 target tables present
  OK inventory_balances.replicated_at column exists
```

(The script prints check-mark symbols instead of `OK`.)

## 5. Next step

Create the Confluent Cloud resources and deploy schemas, connectors and Flink
([runbook phases 3-6](../specs/006-neon-confluent-cloud-runbook.md), also
[`confluent-cloud-setup.md`](confluent-cloud-setup.md)).

## Troubleshooting

- **`wal_level` is not `logical`**: enable Logical Replication in the Neon console (source project).
- **Replication slots exhausted or WAL growing**: each source connector holds one slot
  (`retailsync_ref_slot`, `retailsync_txn_slot`). After deleting connectors drop the idle slots:

  ```sql
  SELECT pg_drop_replication_slot(slot_name)
  FROM pg_replication_slots
  WHERE slot_name LIKE 'retailsync%' AND NOT active;
  ```

- **`SSL connection is required`**: the setup script appends `sslmode=require` when missing; add
  `?sslmode=require` to the string for any other tool.
- **Neon pooled host used by mistake**: connection works but connectors and DDL fail; use the host
  without `-pooler`.
- **Supabase**: not validated for this project. It would need the direct (non-pooler) connection
  and the same roles and publications, so treat it as unsupported.
