# SPEC-006 - Neon + Confluent Cloud Runbook (reference profile)

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](../docs/README.md).

## 1. Objective & Scope

An ordered, copy-paste runbook that takes an empty Neon account and an empty Confluent Cloud
organisation to the verified RetailSync system: 15 managed connectors RUNNING, 3 Flink statements
RUNNING, source and target converged, API serving derived data. Every phase has a gate; do not
continue past a failing gate. Commands are PowerShell from the repo root.

Not covered: the local Docker profile (SPEC-001 section 2) and Grafana (docs/observability.md).

## 2. Verified reference build (2026-11-26, Singapore, examples only, not secrets)

| Item | Value |
|---|---|
| Confluent environment | `env-qn1yk2` (`inventory-sg`), Stream Governance Schema Registry `lsrc-38krd2w` |
| Kafka cluster | `lkc-zmzgkq3` named `retailsync`, Basic, single-zone, aws `ap-southeast-1` |
| Flink compute pool | `lfcp-nv1w6ok` named `retailsync-pool`, max 5 CFU |
| Neon | two projects (source, target), database `neondb`, region AWS ap-southeast-1 |
| Source Alembic head | `20261105_04` |
| Connectors | 2 sources + 11 replication sinks + 2 serving sinks = 15, all RUNNING |
| Flink statements | `retailsync-inventory-availability`, `retailsync-low-stock-alerts`, `retailsync-replenishment-requests` |
| Topics | 11 `retailsync.cdc.*`, `inventory.availability` (6 partitions), `inventory.low_stock_alerts`, `replenishment.requests`, 11 `dlq-lcc-*`, 2 heartbeat |

Your IDs will differ. Never copy IDs from this table into code; they go only into `.env` files.

## 3. Prerequisites

- Windows PowerShell, Python 3.13, Node 20+ (verified on 24), Git.
- Confluent CLI installed and `confluent login` done. The CLI path in the reference build was
  `C:\Users\<you>\confluent\confluent`; add it to `PATH` for the session.
- A Confluent Cloud organisation and a Neon account.
- Session setup:

```powershell
$env:PYTHONIOENCODING = 'utf-8'
python -m venv .venv
# Python 3.13: backend/requirements.txt pins target the Python 3.11 container image and
# psycopg2-binary 2.9.9 has no 3.13 wheel, so install unpinned here.
.\.venv\Scripts\python.exe -m pip install fastapi "uvicorn[standard]" asyncpg "SQLAlchemy[asyncio]" pydantic-settings aiofiles alembic psycopg2-binary pytest httpx
.\.venv\Scripts\python.exe -m pip install -r confluent/scripts/requirements.txt -r scripts/requirements-kafka.txt
Copy-Item .env.example .env
Copy-Item infrastructure/.env.example infrastructure/.env
```

On Python 3.11 you may instead run `pip install -r backend/requirements.txt` (exact pins).

Gate: `.\.venv\Scripts\python.exe -m pytest tests -q` passes (about 126 passed, 21 skipped).

## 4. Phase 1 - Neon projects

1. Create two Neon projects, one **source** and one **target**, both AWS ap-southeast-1 (Singapore), database
   `neondb`.
2. On the **source** project enable *Logical Replication* in the project settings
   (this sets `wal_level=logical`; Neon restarts compute).
3. For both projects copy the **direct** (not `-pooler`) connection string and host.
4. Fill the root `.env` (keys and meanings are in `.env.example`):
   `SOURCE_DB_URL` (source, `postgresql+asyncpg://...`), `SOURCE_DB_NAME`, `SOURCE_DB_PUBLIC_HOST/PORT`,
   `DATABASE_URL_UNPOOLED` (target), `TARGET_DB_NAME`, `TARGET_DB_PUBLIC_HOST/PORT`, `DB_SSLMODE=require`.
   Generate two strong random passwords for `DEBEZIUM_PASS` and `CDC_CONFLUENT_WRITER_PASS`.
   Managed connectors run in Confluent's network, so the Neon hosts must be publicly reachable
   with TLS (Neon is, by default).

Gate: `.\.venv\Scripts\python.exe scripts/setup_neon_db.py env` prints the expected keys without error.

## 5. Phase 2 - Database schema, roles, publications, seed

```powershell
.\.venv\Scripts\python.exe scripts/setup_neon_db.py both      # source + target schema, roles, publications
.\.venv\Scripts\python.exe -m alembic upgrade head            # source only; records alembic_version
.\.venv\Scripts\python.exe db/seeds/seed.py                   # 3 stores + DC-HCM, 200 products, 100 customers, 800 balances
.\.venv\Scripts\python.exe scripts/setup_neon_db.py verify
```

What `both` does: source = `001_schema.sql` + `005_stock_transfers.sql` +
`confluent/01_source_replication_user.sql` (role `debezium_user`, publications `retailsync_ref_pub`
and `retailsync_txn_pub`, `REPLICA IDENTITY FULL` on `inventory_balances`, `products`, `sales_orders`,
`sales_returns`, `stores`). Target = `001`, `002_target_replicated_at`, `004_serving_schema`,
`005`, `006_target_enum_casts` + `confluent/02_target_write_user.sql` (role `cdc_confluent_writer`).
The target has no `alembic_version`; that is expected. Every SQL file is idempotent.

Gate: `verify` shows `wal_level = logical`, both roles, both publications, all 11 source tables and
all 13 target tables, and `inventory_balances.replicated_at`. Seed prints
`Seed complete: ... 800 balances`.

## 6. Phase 3 - Confluent Cloud resources (paid; created manually, see SPEC-001 FR-003)

```powershell
confluent environment create inventory --governance-package essentials
confluent environment use <env-id>
confluent kafka cluster create retailsync --cloud aws --region ap-southeast-1 --availability single-zone --type basic
confluent flink compute-pool create retailsync-pool --cloud aws --region ap-southeast-1 --max-cfu 5
confluent api-key create --resource <lkc-id>                                  # Kafka key
confluent api-key create --resource <lsrc-id>                                 # Schema Registry key
confluent api-key create --resource flink --cloud aws --region ap-southeast-1 # Flink key
confluent api-key create --resource cloud                                     # optional, metrics only
```

Find IDs with `confluent kafka cluster list`, `confluent schema-registry cluster describe`,
`confluent flink compute-pool list`, `confluent organization describe`, and the Kafka bootstrap with
`confluent kafka cluster describe <lkc-id>`.

Fill the Confluent keys:

- root `.env`: `CONFLUENT_ORG_ID`, `CONFLUENT_ENVIRONMENT_ID`, `CONFLUENT_CLUSTER_NAME` (the `lkc-` id,
  used as the CLI `--cluster` value), `CONFLUENT_FLINK_COMPUTE_POOL_ID`, `CONFLUENT_CLOUD_PROVIDER`,
  `CONFLUENT_CLOUD_REGION`, `FLINK_API_KEY`, `FLINK_API_SECRET`.
- `infrastructure/.env`: `KAFKA_BOOTSTRAP`, `KAFKA_SASL_USERNAME/PASSWORD` (the Kafka key),
  `SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_API_KEY/SECRET`, the same cluster/env/pool ids, optional
  `CONFLUENT_METRICS_API_KEY/SECRET`.

Gate: `confluent kafka cluster list` shows the cluster `UP`; `confluent flink compute-pool list` shows
`PROVISIONED`.

## 7. Phase 4 - Schemas and source connectors

```powershell
.\.venv\Scripts\python.exe confluent/scripts/register_schemas.py register --dry-run
.\.venv\Scripts\python.exe confluent/scripts/register_schemas.py register
.\.venv\Scripts\python.exe confluent/scripts/deploy_managed_connectors.py plan                  # secrets redacted
.\.venv\Scripts\python.exe confluent/scripts/deploy_managed_connectors.py deploy --only retailsync-debezium-reference --only retailsync-debezium-transactions
```

If registration reports a mismatched or incompatible subject, re-run with `--replace-mismatched`
or `--replace-incompatible` (documented in the script) and only for `retailsync.cdc.*` subjects.

The sources create the `retailsync.cdc.<table>` topics themselves (1 partition, RF 3, cleanup `delete`,
7-day retention) and the two heartbeat topics `__debezium-heartbeat-<lcc-id>.retailsync-ref|txn`.
Do not pre-create them.

Gate: `deploy_managed_connectors.py status` shows both sources RUNNING; 7 CDC topics exist
(`categories`, `products`, `stores`, `customers`, `inventory_balances`, `sales_orders`,
`sales_order_items`) and message counts equal the seeded row counts (categories 5, products 200,
stores 4, customers 100, inventory_balances 800). The other 4 topics (`restocks`, `stock_transfers`,
`sales_returns`, `sales_return_items`) do not exist yet by design.

## 8. Phase 5 - Flink

```powershell
.\.venv\Scripts\python.exe confluent/scripts/deploy_flink_cloud.py deploy --dry-run
.\.venv\Scripts\python.exe confluent/scripts/deploy_flink_cloud.py deploy --recreate-tables
.\.venv\Scripts\python.exe confluent/scripts/deploy_flink_cloud.py status
```

Do not create the three output topics by hand (SPEC-004 section 3.1.1). If table creation fails with
"topic with different configuration exists", delete the stale output topic and wait about 25 s, then retry.

Gate: `status` shows the 3 statements RUNNING (not FAILED) two minutes later. Output topics
`inventory.availability`, `inventory.low_stock_alerts`, `replenishment.requests` exist.

### 8.1 Low-Stock Alert Key Migration (`store:product:version` -> `store:product`)

When migrating from legacy alert schemas where `alert_id` contained the version:

1. **Pause Sinks:** Pause or delete `retailsync-serving-sink-low-stock-alerts`.
2. **Purge Stale Target Rows:** Execute `TRUNCATE TABLE low_stock_alerts;` on the target database.
3. **Recreate Upsert Topic:** Run `python confluent/scripts/deploy_flink_cloud.py deploy --only 02_low_stock_alerts.sql --recreate-tables`.
4. **Resume Sink:** Deploy/resume `retailsync-serving-sink-low-stock-alerts` with `pk.mode=record_key` and `insert.mode=upsert`.
5. **Verify Retraction:** Verify that when a store is restocked above threshold, Flink emits a tombstone and the target row is deleted.

### 8.2 `--recreate-tables` Impact & Rollback Procedure

Running `deploy_flink_cloud.py deploy --recreate-tables` is potentially destructive:
- It issues `DROP TABLE IF EXISTS` on Confluent Cloud Flink, which drops the associated Kafka topics and Schema subjects for `inventory.availability`, `inventory.low_stock_alerts`, and `replenishment.requests`.
- **Pre-execution Backup:** Pause sink connectors and note consumer offsets.
- **Rollback:** If DDL fails, execute `python confluent/scripts/register_schemas.py register`, recreate topics, and deploy without `--recreate-tables`.

## 9. Phase 6 - Sinks

The four transactional tables with no topic yet need one row first. With the backend running
(Phase 7, step 1) run `python scripts/neon_e2e_check.py` once, or `python scripts/pipeline_demo_run.py`,
which creates an order, a return, a restock and a transfer. Wait until the 4 topics exist
(`confluent kafka topic list`). Then deploy all remaining connectors:

```powershell
.\.venv\Scripts\python.exe confluent/scripts/deploy_managed_connectors.py deploy
.\.venv\Scripts\python.exe confluent/scripts/deploy_managed_connectors.py status
```

`deploy` creates missing connectors and updates existing ones, so it is safe to re-run.

Gate: `status` prints `15 RetailSync managed connectors`, exit code 0 (all RUNNING). Row counts match
between source and target for all 11 tables (compare with `select count(*)`; do not use the DLQ).

## 10. Phase 7 - Application and proof

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

(second terminal)

```powershell
.\.venv\Scripts\python.exe scripts/neon_e2e_check.py
.\.venv\Scripts\python.exe scripts/pipeline_demo_run.py        # expect RESULT: PASS
.\.venv\Scripts\python.exe scripts/generate_lineage.py --check
```

Open `http://127.0.0.1:8000/admin` (pipeline dashboard) and `http://127.0.0.1:8000/docs`. Optional:
`scripts/replenishment_consumer.py --auto-advance` turns `replenishment.requests` into transfers.

Gate: `pipeline_demo_run.py` ends with `RESULT: PASS` and exit code 0.

## 11. Teardown (stop the billing)

```powershell
.\scripts\teardown_cloud.ps1 -DryRun                  # lists what would be deleted
.\scripts\teardown_cloud.ps1 -Force -DeleteApiKeys
```

It finds resources by the `retailsync` name prefix and deletes managed connectors, Flink statements,
the compute pool and the Kafka cluster. It keeps the environment and Schema Registry. Afterwards drop
the idle replication slots on the Neon source, or WAL accumulates:

```sql
SELECT pg_drop_replication_slot('retailsync_ref_slot');
SELECT pg_drop_replication_slot('retailsync_txn_slot');
```

Suspend or delete the Neon projects to stop compute billing.

## 12. Known limitations

1. **No cross-topic ordering.** A child row can reach the target before its parent (errors `23503`,
   `23514`); the sinks retry (`errors.tolerance=none`, `auto.restart.on.user.error=true`).
2. **DLQ is not a failure signal.** Records may sit in `dlq-lcc-*` for `sales_order_items` and
   `sales_return_items` although the rows are on the target. Verify by row counts. Seen only at demo volume.
3. TimestampConverter truncates sub-second precision on replicated timestamps.
4. `fields.whitelist` drops `__deleted`; deletes depend on tombstones and `delete.enabled`.
5. The 4 low-traffic tables produce no topic until one row exists (Phase 6).
6. `replenishment.requests` has no sink and no API route.
7. Stream Lineage draws only Kafka entities; connector-owned names (`connect-lcc-*`, `dlq-lcc-*`)
   cannot be renamed.
8. Cost: Basic cluster, Flink pool, managed connectors and Neon compute all bill while running.
9. The target Neon database has no `alembic_version` (built by raw SQL). Do not run Alembic on it.

## 13. Credential hygiene

Revoke any Neon API key created by tooling (`neon init`) that you do not need, rotate the two DB
role passwords and the Confluent API keys after sharing the environment, and keep both `.env`
files out of Git (already ignored; only `.env.example` templates are tracked).

## 14. Status

Procedure verified end to end on 2026-11-25 except the fresh-account steps in section 6, which were
originally run interactively and are documented here from the CLI help output.
