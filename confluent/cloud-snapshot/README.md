# Confluent Cloud snapshot (2026-11-27)

Read-only record of the live RetailSync Confluent Cloud setup, taken with the Confluent CLI from
repo commit `2d6b9b2` plus uncommitted work. Use it to rebuild the environment later.
It replaces the earlier snapshot of `env-rgnp6k` / `us-east-1`, which no longer exists.

**No secrets are stored here.** Connector passwords and API secrets are `<redacted>`. API key
IDs are omitted. Real values live in the git-ignored `.env` and `infrastructure/.env`.

## What was live

| Item | Value |
|---|---|
| Organization | IBM (`8fc72d27-0633-4897-a93a-65ef5daad619`) |
| Environment | `env-qn1yk2` (`inventory-sg`, Stream Governance Essentials) |
| Kafka cluster | `lkc-zmzgkq3` (`retailsync`, Basic, single-zone, aws `ap-southeast-1`), 30 topics |
| Bootstrap | `pkc-312o0.ap-southeast-1.aws.confluent.cloud:9092` (`SASL_SSL`, `PLAIN`) |
| Schema Registry | `lsrc-38krd2w`, `https://psrc-zy38d.ap-southeast-1.aws.confluent.cloud`, `BACKWARD`, 32 schemas |
| Flink compute pool | `lfcp-nv1w6ok` (`retailsync-pool`, max 5 CFU) |
| Managed connectors | 15, all RUNNING: 2 Debezium sources, 11 replication sinks, 2 serving sinks |
| Flink statements | `retailsync-inventory-availability`, `retailsync-low-stock-alerts`, `retailsync-replenishment-requests` (`flink-statements.json` also lists 7 completed DDL statements) |
| Neon source host | `ep-falling-haze-biaq0j3b.c-5.ap-southeast-1.aws.neon.tech` (database `neondb`) |
| Neon target host | `ep-shy-poetry-bi4ecbs8.c-5.ap-southeast-1.aws.neon.tech` (database `neondb`) |

IDs, bootstrap and Neon hosts change on recreate. Treat them as examples, not values to paste.

## Files

| File | Content |
|---|---|
| `environment.json`, `cluster.json`, `compute-pool.json`, `schema-registry.json` | Resource definitions |
| `topics.json` | 30 topics: partitions, replication factor, `cleanup.policy`, retention, `min.insync.replicas` |
| `connectors/*.json` | Full config of each of the 15 connectors, secrets redacted |
| `flink-statements.json` | Statement names, SQL text and status |
| `schema-subjects.json` | 30 Schema Registry subjects |
| `api-keys.json` | Which keys existed (purpose, resource, owner). No key IDs or secrets |

## Rebuild order

The tracked source of truth is the repo, not these JSON files. Connector and Flink definitions are
regenerated from `confluent/connectors/`, `confluent/flink-cloud/` and `confluent/schemas/`.
Use the snapshot to compare the result. The full runbook with gates is
[`specs/006-neon-confluent-cloud-runbook.md`](../../specs/006-neon-confluent-cloud-runbook.md).

1. **Neon**: two projects in `ap-southeast-1`, logical replication enabled on the source, then
   `scripts/setup_neon_db.py both`, `alembic upgrade head`, `db/seeds/seed.py`,
   `scripts/setup_neon_db.py verify`. Migrations `007` and `008` (order statuses) are part of
   `setup_neon_db.py`. Alembic head is `20261127_05`.
2. **Confluent resources** (section 6 of the runbook):
   ```powershell
   confluent environment create inventory --governance-package essentials
   confluent kafka cluster create retailsync --cloud aws --region ap-southeast-1 --availability single-zone --type basic
   confluent flink compute-pool create retailsync-pool --cloud aws --region ap-southeast-1 --max-cfu 5
   ```
   Then create the Kafka, Schema Registry and Flink API keys and fill `.env` and
   `infrastructure/.env` from the `*.env.example` templates.
3. **Schemas and sources**: `register_schemas.py register`, then
   `deploy_managed_connectors.py deploy --only retailsync-debezium-reference --only retailsync-debezium-transactions`.
4. **Flink**: `deploy_flink_cloud.py deploy --recreate-tables`.
5. **Remaining sinks**: create one row in each low-traffic table (`scripts/pipeline_demo_run.py`) so
   the 4 missing CDC topics exist, then `deploy_managed_connectors.py deploy`.
6. **Prove it**: `scripts/pipeline_demo_run.py` must end with `RESULT: PASS`.

## Things to keep in mind

- Do not pre-create `retailsync.cdc.*` or the three Flink output topics; the connectors and Flink
  create them with the right config.
- Topics named `dlq-lcc-*` and `__debezium-heartbeat-lcc-*` embed connector IDs and are recreated
  by Confluent. `topics.json` lists them for reference only.
- All 3 running Flink statements carried a `HIGH_STATE_OPERATOR_WITHOUT_TTL` warning, and
  `retailsync-inventory-availability` also `UPSERT_AND_PRIMARY_KEYS_DIFFERENT`. They run, but with
  unbounded state, so CFU use can grow over time.
- Billing: Basic cluster, Flink pool and 15 connectors accrue cost while running.
  `scripts/teardown_cloud.ps1 -DryRun` lists what it would delete.
- After teardown, drop the Neon replication slots `retailsync_ref_slot` and `retailsync_txn_slot`.
