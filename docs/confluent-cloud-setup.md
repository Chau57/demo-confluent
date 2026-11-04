# Confluent Cloud setup

Record of the Confluent Cloud resources created for RetailSync and how the repository uses
them. No secrets are stored here. Credentials live in git-ignored `.env` files.

## Resources

| Item | Value |
|---|---|
| Organization | IBM (`8fc72d27-0633-4897-a93a-65ef5daad619`) |
| Environment | `env-rgnp6k` (`inventory`, Stream Governance Essentials) |
| Kafka cluster | `lkc-w7km79g` (`retailsync`, Basic, single-zone, AWS `us-east-1`) |
| Bootstrap | `pkc-oxqxx9.us-east-1.aws.confluent.cloud:9092` (`SASL_SSL`, `PLAIN`) |
| Schema Registry | `lsrc-57ynxvg`, `https://psrc-z6mnmyr.us-east-1.aws.confluent.cloud`, `BACKWARD` |
| Flink compute pool | `lfcp-dozxo27` (`retailsync-pool`, max 5 CFU) |
| Flink statements | `retailsync-inventory-availability`, `retailsync-low-stock-alerts`, `retailsync-customer-loyalty` |

Confluent Cloud rejects topics whose replication factor is not 3.

## API keys

| Purpose | Resource | Stored in |
|---|---|---|
| Flink REST (`run_flink_sql.py`) | `flink-region` aws.us-east-1 | `.env` (`FLINK_API_KEY`, `FLINK_API_SECRET`) |
| Kafka clients and Connect | `lkc-w7km79g` | `infrastructure/.env` (`KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD`) |
| Schema Registry | `lsrc-57ynxvg` | `infrastructure/.env` (`SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET`) |

List with `confluent api-key list`. A secret is shown only once, at creation.

## Variables

Root `.env` (Flink): `FLINK_API_KEY`, `FLINK_API_SECRET`, `CONFLUENT_ORG_ID`,
`CONFLUENT_ENVIRONMENT_ID`, `CONFLUENT_CLUSTER_NAME`, `CONFLUENT_FLINK_COMPUTE_POOL_ID`,
`CONFLUENT_CLOUD_PROVIDER`, `CONFLUENT_CLOUD_REGION`.

`infrastructure/.env` (Kafka, Connect, Schema Registry): `KAFKA_BOOTSTRAP`,
`KAFKA_SECURITY_PROTOCOL=SASL_SSL`, `KAFKA_SASL_MECHANISM=PLAIN`, `KAFKA_SASL_USERNAME`,
`KAFKA_SASL_PASSWORD`, `KAFKA_REPLICATION_FACTOR=3`, `SCHEMA_REGISTRY_URL`,
`SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET`.

## Topics

CDC topics (1 partition, `cleanup.policy=compact`, RF 3), one per replicated table, as defined
in [`cdc-contracts.md`](cdc-contracts.md):

`retailsync.cdc.` + `categories`, `products`, `stores`, `customers`, `inventory_balances`,
`inventory_movements`, `sales_orders`, `sales_order_items`, `sales_returns`,
`sales_return_items`.

Connect internal topics (compacted, RF 3): `retailsync.connect-configs` (1 partition),
`retailsync.connect-offsets` (6), `retailsync.connect-status` (3).

Debezium heartbeat topics, one per connector `topic.prefix`:
`__debezium-heartbeat.retailsync-ref` and `__debezium-heartbeat.retailsync-txn`. Confluent Cloud
does not auto-create them, and a missing heartbeat topic makes the connector's producer fail with
`UNKNOWN_TOPIC_OR_PARTITION` and stalls CDC. Create both before registering the connectors:

```powershell
foreach ($t in "__debezium-heartbeat.retailsync-ref", "__debezium-heartbeat.retailsync-txn") {
  confluent kafka topic create $t --partitions 1 --config cleanup.policy=delete
}
```

`__debezium-heartbeat.retailsync` (from the former single connector) is no longer used.

Flink output topics (created by the Cloud Flink tables in `confluent/flink-cloud/`):
`inventory.availability` (6 partitions), `inventory.low_stock_alerts` and `customer.loyalty_scores`
(1 partition each), all with replication factor 3. The leftover `inventory.transactions` topic from
the earlier `run_flink_sql.py` demo has been deleted.

Smoke-test topic: `retailsync.python-smoke`.

## Running Connect against Confluent Cloud

[`docker-compose.cloud.yml`](../docker-compose.cloud.yml) overrides the `connect` service so
that it uses the Cloud cluster, with SASL settings for the worker, producer, consumer and admin
clients. It removes the dependency on the local Kafka and Schema Registry containers.

Prerequisites in the root `.env` (git-ignored): `DEBEZIUM_PASS` and `CDC_CONFLUENT_WRITER_PASS`.
Apply `confluent/01_source_replication_user.sql` to the source database and
`db/migrations/002_target_replicated_at.sql`, `db/migrations/004_serving_schema.sql` and
`confluent/02_target_write_user.sql` to the target (see `infrastructure/scripts/deploy.sh`
for the exact `psql` calls).

```powershell
docker compose -p retailsync --env-file .env --env-file infrastructure/.env `
  -f docker-compose.yml -f docker-compose.confluent.yml -f docker-compose.cloud.yml `
  up -d --no-deps connect postgres-source postgres-confluent-target
.\confluent\scripts\register_connectors.ps1 -Cloud
```

Use `-p retailsync` (the project name that `infrastructure/docker-compose.yml` uses). Without
it, Compose defaults to the directory name (`demo`) and fails with a container-name conflict
on `retail-*`. `--no-deps` keeps the local Kafka, ZooKeeper and Schema Registry stopped.

`-Cloud` rewrites each connector's converter settings to the Cloud Schema Registry URL with
`basic.auth.credentials.source=USER_INFO`. The connector JSON files stay on the local defaults,
so the local workflow is unchanged.

These are self-managed connectors running in local Docker, so they do not appear in the
Confluent Cloud "Connectors" page. Check them with `http://localhost:8083/connectors?expand=status`.

Status: verified end to end. All 15 connectors are RUNNING against `lkc-w7km79g`, and the seeded
rows (5 categories, 3 stores, 200 products, 100 customers, 600 balances) reach both the Cloud
topics and the target database. The pre-registered Schema Registry contracts match the schemas
Debezium registers (`register_schemas.py` was aligned to them, including `connect.default`
values for columns with function defaults such as `gen_random_uuid()` and `now()`).

### Flink jobs on Confluent Cloud

In the Cloud profile the three Flink jobs run in Confluent Cloud for Apache Flink (compute pool
`lfcp-dozxo27`) instead of the local Flink containers. Cloud links a Flink statement to its input
and output topics, so Stream Lineage shows one connected graph from the CDC topics through the
Flink statements to the serving topics. Kafka clients on your machine (Debezium, the sinks) are
not linked that way.

The Cloud SQL lives in [`confluent/flink-cloud/`](../confluent/flink-cloud/) and has the same
business logic as `confluent/flink/` (which stays the local Apache Flink 1.18 profile). The
dialects differ, so the two are separate files:

| Local Flink 1.18 (`confluent/flink/`) | Confluent Cloud Flink (`confluent/flink-cloud/`) |
| --- | --- |
| Declares source tables with the `kafka` connector and `debezium-avro-confluent` | The CDC topics are already tables in the catalog, derived from Schema Registry |
| `upsert-kafka` / `kafka` sinks with explicit bootstrap and registry URLs | `CREATE TABLE` with `changelog.mode`, `avro-registry` formats and `DISTRIBUTED BY` |
| Views for the loyalty steps | Common table expressions in one statement |
| `CURRENT_TIMESTAMP` for `as_of` | The source row time (`$rowtime`), because Cloud rejects non-deterministic columns in updating queries |

```powershell
python confluent/scripts/deploy_flink_cloud.py deploy --recreate-tables   # first run, or after a schema change
python confluent/scripts/deploy_flink_cloud.py status
python confluent/scripts/deploy_flink_cloud.py delete                     # stop the three statements
```

The script uses `FlinkStatementsClient` from `run_flink_sql.py` and the root `.env` Flink
credentials. It is an explicit Cloud profile command. The local lifecycle scripts under
`infrastructure/scripts/` still do not call Confluent Cloud APIs.

Notes:

- The statements are named `retailsync-inventory-availability`, `retailsync-low-stock-alerts` and
  `retailsync-customer-loyalty`. The earlier `inventory-availability-pipeline` statement was set
  to stopped and is no longer used (`inventory.transactions` is not part of the retail design).
- `--recreate-tables` drops the three output tables, which also deletes their topics. Use it when
  an output table definition changes, because an `INSERT` cannot change an existing table.
- The sinks read the new output topics with `AvroConverter`. The upsert sink for
  `inventory.low_stock_alerts` is keyed by `alert_id`, so `serving-sink-low-stock-alerts.json`
  uses `pk.mode=record_key` and `delete.enabled=true`.
- `REPLICA IDENTITY FULL` on the four tables Flink reads is still set by
  `confluent/01_source_replication_user.sql`. It is required by the local Flink format. Cloud
  Flink works without it, but changing it back would break the local profile.
- Cloud Flink is billed by CFU while a statement runs. `deploy_flink_cloud.py delete` stops it.

Status: verified end to end. The three statements are RUNNING and All 15 connectors are RUNNING.
After the seed data and a few test changes (stock updates, one completed order with a return),
the target database holds 600 `inventory_availability` rows, the low-stock alerts and the
loyalty account. A later stock update flowed through source, Debezium, Cloud Flink and the
serving sink into the target within about a minute.

### Fully managed connectors (full Stream Lineage)

Stream Lineage draws connector nodes only for connectors that run inside Confluent Cloud. The
self-managed Docker workers above show up only as anonymous clients. To get the same graph as the
"Pipeline overview" in [`data-lineage.md`](data-lineage.md) (source connector → `retailsync.cdc.*` →
three Flink statements → serving topics → sink connectors), deploy the 15 connectors as managed
connectors:

```powershell
python confluent/scripts/deploy_managed_connectors.py plan      # prints redacted configs, sends nothing
python confluent/scripts/deploy_managed_connectors.py deploy
python confluent/scripts/deploy_managed_connectors.py status
python confluent/scripts/deploy_managed_connectors.py delete    # stops billing for the connectors
```

The script derives each managed config from `confluent/connectors/*.json` (same connector names,
topics and keys) and uses the Confluent CLI (`confluent login` first).

| Self-managed | Fully managed |
| --- | --- |
| `io.debezium...PostgresConnector` + `ByLogicalTableRouter` | `PostgresCdcSourceV2` + `TopicRegexRouter` (`retailsync.public.x` → `retailsync.cdc.x`) |
| `JdbcSinkConnector` + `ExtractNewRecordState` | `PostgresSink` with no SMT |

Requirements and consequences:

- The databases must be reachable from Confluent Cloud over the internet with TLS. Add to the root
  `.env`: `SOURCE_DB_PUBLIC_HOST/PORT`, `TARGET_DB_PUBLIC_HOST/PORT` (and optionally `DB_SSLMODE`).
  Local Docker databases need a public TCP tunnel or a cloud-hosted Postgres. `wal_level=logical`
  and the `retailsync_ref_pub` and `retailsync_txn_pub` publications on the source stay as they are.
- Managed sinks have no `ExtractNewRecordState`, so the source runs with `after.state.only=true`
  and the CDC topics carry flat rows instead of the Debezium envelope. The registered subjects
  (`confluent/schemas/retailsync.cdc.*`) and the three Cloud Flink statements, which read the
  topics as Debezium changelogs, must be recreated for flat rows: run `deploy_flink_cloud.py
  deploy --recreate-tables` after the source has produced to fresh topics, and check each table's
  `changelog.mode` (`SHOW CREATE TABLE`).
- Stop the self-managed workers before deploying: both would use the replication slots\r\n  `retailsync_ref_slot` and `retailsync_txn_slot` and the same sink table keys.
- Open **Stream Lineage** in the Cloud Console for cluster `lkc-w7km79g`. PostgreSQL and the API
  are outside Kafka, so they are not drawn; the Mermaid diagram remains the end-to-end view.

Not yet verified against a live cluster: the connectors need reachable databases.

## Verification already done

- `scripts/kafka_smoke.py` produced and consumed an event on `retailsync.python-smoke`
  (`KAFKA_REPLICATION_FACTOR=3`).
- `run_flink_sql.py` started the pipeline. Test input of +10 and -3 for `A1|NYC` and +5 for
  `B2|SFO` produced available quantities 7 and 5.

## Teardown and cost

The cluster, the compute pool and the running Flink statements are billed while they exist.

```powershell
python confluent/scripts/deploy_flink_cloud.py delete
confluent flink statement delete inventory-availability-pipeline --cloud aws --region us-east-1 --environment env-rgnp6k
confluent flink compute-pool delete lfcp-dozxo27 --environment env-rgnp6k
confluent kafka cluster delete lkc-w7km79g --environment env-rgnp6k
```

Delete unused API keys with `confluent api-key delete <key>`.
