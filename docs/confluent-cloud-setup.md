# Confluent Cloud setup

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

Reference description of the Confluent Cloud resources used by RetailSync and how the repository
uses them. The step-by-step build is [`specs/006-neon-confluent-cloud-runbook.md`](../specs/006-neon-confluent-cloud-runbook.md).
No secrets are stored here; credentials live in the git-ignored `.env` and `infrastructure/.env`.

## Resources (reference build, 2026-11-26)

| Item | Value |
|---|---|
| Environment | `env-qn1yk2` (`inventory-sg`, Stream Governance Essentials) |
| Kafka cluster | `lkc-zmzgkq3` (`retailsync`, Basic, single-zone, AWS `ap-southeast-1`) |
| Bootstrap | `pkc-xxxxx.ap-southeast-1.aws.confluent.cloud:9092` (`SASL_SSL`, `PLAIN`); read it with `confluent kafka cluster describe` |
| Schema Registry | `lsrc-38krd2w`, `https://psrc-zy38d.ap-southeast-1.aws.confluent.cloud`, compatibility `BACKWARD` |
| Flink compute pool | `lfcp-nv1w6ok` (`retailsync-pool`, max 5 CFU) |
| Flink statements | `retailsync-inventory-availability`, `retailsync-low-stock-alerts`, `retailsync-replenishment-requests` |
| Managed connectors | 15 (2 sources, 11 replication sinks, 2 serving sinks), all `retailsync-*` |

IDs change when the cluster is recreated; the scripts discover resources by name or read the IDs
from `.env`. Confluent Cloud rejects topics whose replication factor is not 3.

## API keys

| Purpose | Resource | Stored in |
|---|---|---|
| Flink REST (`flink_client.py`) | `flink` region `aws.ap-southeast-1` | `.env` (`FLINK_API_KEY`, `FLINK_API_SECRET`) |
| Kafka clients and managed connectors | the cluster | `infrastructure/.env` (`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`) |
| Schema Registry | the registry | `infrastructure/.env` (`SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET`) |
| Metrics (optional, observability) | `cloud` | `infrastructure/.env` (`CONFLUENT_METRICS_API_KEY`, `CONFLUENT_METRICS_API_SECRET`) |

Create with `confluent api-key create --resource ...` (see the runbook); list with
`confluent api-key list`. A secret is shown only once, at creation.

## Variables

Root `.env`: `FLINK_API_KEY`, `FLINK_API_SECRET`, `CONFLUENT_ORG_ID`, `CONFLUENT_ENVIRONMENT_ID`,
`CONFLUENT_CLUSTER_NAME` (the `lkc-` id), `CONFLUENT_FLINK_COMPUTE_POOL_ID`,
`CONFLUENT_CLOUD_PROVIDER`, `CONFLUENT_CLOUD_REGION`, plus the Neon and role-password keys.

`infrastructure/.env`: `KAFKA_BOOTSTRAP`, `KAFKA_SECURITY_PROTOCOL=SASL_SSL`,
`KAFKA_SASL_MECHANISM=PLAIN`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`,
`KAFKA_REPLICATION_FACTOR=3`, `SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_API_KEY`,
`SCHEMA_REGISTRY_API_SECRET`. Full templates: `.env.example`, `infrastructure/.env.example`.

## Topics

CDC topics, one per replicated table, created by the managed source connectors
(1 partition, RF 3, `cleanup.policy=delete`, 7-day retention), contracts in
[`cdc-contracts.md`](cdc-contracts.md):

`retailsync.cdc.` + `categories`, `products`, `stores`, `customers`, `inventory_balances`,
`restocks`, `stock_transfers`, `sales_orders`, `sales_order_items`, `sales_returns`,
`sales_return_items`.

`restocks`, `stock_transfers`, `sales_returns` and `sales_return_items` appear only after the first
row is written to the source table.

Connector-owned topics are created automatically and must not be pre-created or renamed:

- Heartbeats: `__debezium-heartbeat-<lcc-id>.retailsync-ref` and `...retailsync-txn`.
- Sink dead-letter topics: `dlq-lcc-<id>`, one per sink.

Flink output topics, created by the Cloud tables in `confluent/flink-cloud/`:
`inventory.availability` (6 partitions, compact), `inventory.low_stock_alerts` (1 partition, delete,
7 days) and `replenishment.requests` (1 partition, compact). Do not pre-create
`replenishment.requests`: the catalog would infer an append table and the upsert
`CREATE TABLE IF NOT EXISTS` would do nothing.

## Flink on Confluent Cloud

The three statements run in Confluent Cloud for Apache Flink. Cloud links a statement to its
input and output topics, so Stream Lineage shows one connected graph from the CDC topics through
the statements to the serving topics. The Cloud SQL lives in
`confluent/flink-cloud/` (separate deployment bundle) and implements the same logic as the local
Apache Flink 1.18 files in `confluent/flink/`; the dialects differ:

| Local Flink 1.18 (`confluent/flink/`) | Confluent Cloud Flink (`confluent/flink-cloud/`) |
| --- | --- |
| Source tables declared with the `kafka` connector and `debezium-avro-confluent` | CDC topics are already catalog tables, derived from Schema Registry |
| `upsert-kafka` / `kafka` sinks with explicit bootstrap and registry URLs | `CREATE TABLE` with `changelog.mode`, `avro-registry` formats and `DISTRIBUTED BY` |
| `CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))` for `as_of` | `$rowtime`, because Cloud rejects non-deterministic columns in updating queries |

```powershell
python confluent/scripts/deploy_flink_cloud.py deploy --recreate-tables   # first run, or after a schema change
python confluent/scripts/deploy_flink_cloud.py status
python confluent/scripts/deploy_flink_cloud.py delete                     # stop the three statements
```

The script uses `FlinkStatementsClient` from `confluent/scripts/flink_client.py` and the root `.env`
Flink credentials. `--recreate-tables` drops the three output tables, which also deletes their
topics; use it when an output table definition changes, because an `INSERT` cannot change an
existing table. Cloud Flink bills by CFU while a statement runs.

## Fully managed connectors

Stream Lineage draws connector nodes only for connectors running inside Confluent Cloud, so the
reference profile deploys all 15 as managed connectors:

```powershell
python confluent/scripts/deploy_managed_connectors.py plan      # prints redacted configs, sends nothing
python confluent/scripts/deploy_managed_connectors.py deploy
python confluent/scripts/deploy_managed_connectors.py status
python confluent/scripts/deploy_managed_connectors.py delete    # stops billing for the connectors
```

The script derives each managed config from `confluent/connectors/*.json` (same names, topics and
keys) and uses the Confluent CLI (`confluent login` first).

| Self-managed (local profile) | Fully managed (reference) |
| --- | --- |
| `io.debezium...PostgresConnector` + `ByLogicalTableRouter` | `PostgresCdcSourceV2` + `TopicRegexRouter` (`<prefix>.public.x` to `retailsync.cdc.x`) |
| `JdbcSinkConnector` + `ExtractNewRecordState` | `PostgresSink`, flat rows, `fields.whitelist` and `TimestampConverter` per table |

Requirements and consequences:

- The databases must be reachable from Confluent Cloud over the internet with TLS (Neon is). Set
  `SOURCE_DB_PUBLIC_HOST/PORT`, `TARGET_DB_PUBLIC_HOST/PORT` and `DB_SSLMODE` in the root `.env`.
  `wal_level=logical` and the `retailsync_ref_pub` / `retailsync_txn_pub` publications stay as
  created by `confluent/01_source_replication_user.sql`.
- Managed sinks have no `ExtractNewRecordState`, so the sources run with `after.state.only=true` and
  the CDC topics carry flat rows. The registered subjects (`confluent/schemas/retailsync.cdc.*`) and the
  Cloud Flink statements are built for flat rows.
- Do not run self-managed workers at the same time: both would use the replication slots
  `retailsync_ref_slot` and `retailsync_txn_slot`.
- Open **Stream Lineage** in the Cloud Console for the cluster. PostgreSQL and the API are outside
  Kafka, so they are not drawn; the diagram in [`data-lineage.md`](data-lineage.md) is the end-to-end view.
- Known behaviour of the sinks (ordering, DLQ, timestamp precision): see SPEC-003 section 7.

## Optional: self-managed Connect against Confluent Cloud (local profile)

[`docker-compose.cloud.yml`](../docker-compose.cloud.yml) overrides the `connect` service to use the
Cloud cluster and Schema Registry with the local Postgres containers. Register the connectors with
`.\confluent\scripts\register_connectors.ps1 -Cloud`. These workers do not appear on the Cloud
"Connectors" page. This path is not validated live in the current repository state; the reference
profile is the managed one above.

## Teardown and cost

The cluster, the compute pool, the running Flink statements and the managed connectors are billed
while they exist. Run `confluent login`, then the teardown script. It finds resources by the
`retailsync` name prefix, so it still works after the cluster is recreated with new IDs:

```powershell
.\scripts\teardown_cloud.ps1 -DryRun                  # list what would be deleted
.\scripts\teardown_cloud.ps1                          # asks you to type DELETE
.\scripts\teardown_cloud.ps1 -Force -DeleteApiKeys    # no prompt, also removes the cluster's API keys
```

It deletes managed connectors, Flink statements, the compute pool and the Kafka cluster (and stops
a local `retail-connect` container if one exists), then checks that none are left. The environment
and its Schema Registry are not deleted, because they cannot be removed separately. Afterwards drop
the replication slots on the Neon source (`pg_drop_replication_slot('retailsync_ref_slot')` and
`'retailsync_txn_slot'`). Delete unused API keys with `confluent api-key delete <key>`.
