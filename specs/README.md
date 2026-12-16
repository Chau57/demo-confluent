# RetailSync specifications

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](../docs/README.md).

These six files are the only primary specifications for RetailSync. Together with the two
`.env.example` templates they are sufficient to rebuild the reference system.

1. [`001-foundation.md`](001-foundation.md) - profiles, configuration contract, repository layout
2. [`002-retail-core.md`](002-retail-core.md) - FastAPI + PostgreSQL application and UI
3. [`003-cdc-replication.md`](003-cdc-replication.md) - Debezium and replication sinks
4. [`004-flink-processing.md`](004-flink-processing.md) - Flink jobs and serving outputs
5. [`005-integration-validation.md`](005-integration-validation.md) - proof scripts and tests
6. [`006-neon-confluent-cloud-runbook.md`](006-neon-confluent-cloud-runbook.md) - ordered build runbook

Profile rule: **Neon + Confluent Cloud is the reference profile.** Anything not marked "local"
applies to it. The local Docker profile is optional and not validated live. Follow
SPEC-006 when you need commands; SPEC-001 to SPEC-005 define what each part must do.

Implementation order is `001 -> 002 -> 003 -> 004 -> 005`, executed through the phases of `006`.
A later spec may start only when its dependencies are met. Components removed on purpose
(ksqlDB, the Kafka command bus, loyalty processing, the UCI dataset ingestion) must not return.
