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
| Flink statement | `inventory-availability-pipeline` (continuous aggregation) |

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

Debezium heartbeat topic: `__debezium-heartbeat.retailsync`.

Flink topics (created by `run_flink_sql.py`): `inventory.transactions`,
`inventory.availability` (6 partitions, RF 3). The availability sink key column must be named
`key` because it uses the `raw` key format.

Smoke-test topic: `retailsync.python-smoke`.

## Running Connect against Confluent Cloud

[`docker-compose.cloud.yml`](../docker-compose.cloud.yml) overrides the `connect` service so
that it uses the Cloud cluster, with SASL settings for the worker, producer, consumer and admin
clients. It removes the dependency on the local Kafka and Schema Registry containers.

```powershell
docker compose --env-file infrastructure/.env `
  -f docker-compose.yml -f docker-compose.confluent.yml -f docker-compose.cloud.yml `
  up -d connect postgres-source postgres-confluent-target
.\confluent\scripts\register_connectors.ps1 -Cloud
```

`-Cloud` rewrites each connector's converter settings to the Cloud Schema Registry URL with
`basic.auth.credentials.source=USER_INFO`. The connector JSON files stay on the local defaults,
so the local workflow is unchanged.

Status: the overlay validates with `docker compose config`, and the CDC static tests pass.
It has not been run, because the Docker engine returned HTTP 500 during setup. Verify with
`confluent/scripts/cdc_lifecycle.sh status` once Docker works.

## Verification already done

- `scripts/kafka_smoke.py` produced and consumed an event on `retailsync.python-smoke`
  (`KAFKA_REPLICATION_FACTOR=3`).
- `run_flink_sql.py` started the pipeline. Test input of +10 and -3 for `A1|NYC` and +5 for
  `B2|SFO` produced available quantities 7 and 5.

## Teardown and cost

The cluster, the compute pool and the running Flink statement are billed while they exist.

```powershell
confluent flink statement delete inventory-availability-pipeline --cloud aws --region us-east-1 --environment env-rgnp6k
confluent flink compute-pool delete lfcp-dozxo27 --environment env-rgnp6k
confluent kafka cluster delete lkc-w7km79g --environment env-rgnp6k
```

Delete unused API keys with `confluent api-key delete <key>`.
