# RetailSync CDC replication

This directory implements SPEC-003: PostgreSQL `pgoutput` → Debezium → governed Avro
topics → JDBC upsert replica. It does not use Flink.

The definitive topic, key, envelope, snapshot, delete, partition, cleanup, and compatibility
contracts are in [`docs/cdc-contracts.md`](../docs/cdc-contracts.md).

## Local workflow

1. Copy `.env.example` to `.env` and set `DEBEZIUM_PASS` and
   `CDC_CONFLUENT_WRITER_PASS`.
2. Provision infrastructure with `bash infrastructure/scripts/provision.sh`.
3. Create roles and deploy with `bash infrastructure/scripts/deploy.sh connectors`.
4. Run `bash confluent/scripts/cdc_lifecycle.sh status` and
   `bash confluent/scripts/cdc_lifecycle.sh converge 60`.

The source uses `retailsync_cdc_pub` and `retailsync_cdc_slot`. Kafka topic names are
`retailsync.cdc.<table>`. The source retains the Debezium envelope; JDBC sinks unwrap it,
upsert by the Avro record key, and turn tombstones into hard deletes. The inventory balance
sink declares both `store_id` and `product_id` as its key.

Cleanup previews by default and names every resource explicitly:

```bash
bash confluent/scripts/cdc_lifecycle.sh cleanup
bash confluent/scripts/cdc_lifecycle.sh cleanup --execute
bash confluent/scripts/cdc_lifecycle.sh cleanup --execute --topics --confirm-topics=delete-retailsync-cdc-topics
```

## Tests

Run static contracts with `python -m pytest tests/test_cdc_replication.py`. With the local
stack deployed, `.\confluent\run_replication_tests.ps1` runs snapshot, mutation, delete,
restart, and duplicate-delivery acceptance coverage.
