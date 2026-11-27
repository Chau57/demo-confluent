# RetailSync CDC replication

This directory implements SPEC-003: PostgreSQL `pgoutput` → Debezium → governed Avro
topics → JDBC upsert replica. It does not use Flink for replication. It also holds the
Flink SQL (`flink-cloud/`, `flink/`) for SPEC-004.

The reference profile is **Neon + Confluent Cloud with fully managed connectors**. Follow
[`specs/006-neon-confluent-cloud-runbook.md`](../specs/006-neon-confluent-cloud-runbook.md):

- `connectors/*.json` + `scripts/deploy_managed_connectors.py` (managed Debezium and JDBC sinks)
- `flink-cloud/*.sql` + `scripts/deploy_flink_cloud.py` (Cloud Flink, via `scripts/flink_client.py`)
- `scripts/register_schemas.py` (Schema Registry)

The definitive topic, key, envelope, snapshot, delete, partition, cleanup, and compatibility
contracts are in [`docs/cdc-contracts.md`](../docs/cdc-contracts.md). The sections below
describe the optional local self-managed profile.

## Local workflow (optional profile)

1. Copy `.env.example` to `.env` and set `DEBEZIUM_PASS` and
   `CDC_CONFLUENT_WRITER_PASS`.
2. Provision infrastructure with `bash infrastructure/scripts/provision.sh`.
3. Create roles and deploy with `bash infrastructure/scripts/deploy.sh connectors`.
4. Run `bash confluent/scripts/cdc_lifecycle.sh status` and
   `bash confluent/scripts/cdc_lifecycle.sh converge 60`.

Two Debezium connectors read the source so that rarely-changing tables are isolated from busy ones:
`retailsync-debezium-reference` (`categories`, `products`, `stores`, `customers`; publication
`retailsync_ref_pub`, slot `retailsync_ref_slot`) and `retailsync-debezium-transactions`
(`inventory_balances`, `restocks`, `stock_transfers`, `sales_*`; publication `retailsync_txn_pub`, slot
`retailsync_txn_slot`). Kafka topic names
are `retailsync.cdc.<table>` for both. The sources retain the Debezium envelope; JDBC sinks unwrap it,
upsert by the Avro record key, and turn tombstones into hard deletes. The inventory balance
sink declares both `store_id` and `product_id` as its key.

Cleanup previews by default and names every resource explicitly:

```bash
bash confluent/scripts/cdc_lifecycle.sh cleanup
bash confluent/scripts/cdc_lifecycle.sh cleanup --execute
bash confluent/scripts/cdc_lifecycle.sh cleanup --execute --topics --confirm-topics=delete-retailsync-cdc-topics
```

## Schema Registry contracts

`python confluent/scripts/register_schemas.py register --dry-run` previews, and `register`
applies, Avro schemas for all eleven CDC topics (full Debezium envelope, structured keys) plus
the heartbeat, Connect internal and smoke topics. `export` writes the same schemas to
`confluent/schemas/`. Use `--replace-incompatible` only for empty topics: it deletes a subject
whose existing schema is not BACKWARD compatible. Credentials come from the git-ignored
`infrastructure/.env`.

## Tests

Run static contracts with `python -m pytest tests/test_cdc_replication.py`. With the local
stack deployed, `.\confluent\run_replication_tests.ps1` runs snapshot, mutation, delete,
restart, and duplicate-delivery acceptance coverage.
