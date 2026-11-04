# SPEC-001 - Foundation & Infrastructure

## 1. Objective & Scope

Establish the architecture, runtime choice, repository boundaries, configuration model,
and safe lifecycle for RetailSync. This phase does not provision paid cloud resources and
does not replace the existing business implementation.

The current repository is an inventory CDC demonstration. Reusable assets are PostgreSQL
logical replication, Debezium/JDBC connector configurations, async FastAPI/SQLAlchemy,
row-locking inventory mutations, Docker Compose, and Apache Flink SQL. The custom Kafka
command bus, app-published inventory facts, transfer flow, ksqlDB, and technical comparison
dashboards do not belong in the target MVP.

## 2. Functional Requirements

- FR-001: A clean checkout has one documented command to start local infrastructure.
- FR-002: Provisioning is idempotent and creates only project-owned local resources.
- FR-003: Deployment supports `connectors`, `flink`, and `all` components.
- FR-004: Status distinguishes `RUNNING`, `STOPPED`, `FAILED`, and `UNKNOWN` where supported.
- FR-005: Destruction defaults to a dry run, requires confirmation, and preserves volumes
  unless the operator explicitly requests their removal.
- FR-006: Source transactions remain available when Kafka or Flink is unavailable.
- FR-007: No script provisions Confluent Cloud or any paid resource without explicit approval.

## 3. Technical Design

### Runtime decision

Use the existing self-managed local stack for the MVP baseline:

- Confluent Platform 7.6.1 broker, Schema Registry, and Kafka Connect.
- Debezium PostgreSQL connector 2.5.4 and JDBC connector 10.7.6, installed into Connect.
- Apache Flink 1.18 with Kafka and Confluent Avro connector JARs.
- PostgreSQL 16 source and target databases.
- `confluent-kafka` is the standard client for Python Kafka utilities and any future
  idempotent serving writer; application transactions still reach Kafka through CDC.

This avoids paid cloud provisioning and keeps source PostgreSQL reachable. Confluent Cloud
Flink remains an optional future profile, not a mixed default. Its SQL dialect, managed
catalog, authentication, networking, and statement lifecycle differ from local Apache Flink.
`run_flink_sql.py` is therefore legacy/experimental until SPEC-004 chooses a cloud profile.

Compatibility constraints:

- Connector images/plugins and Flink connector JARs must remain version-pinned and tested
  together before upgrades.
- Debezium Avro records use primary-key record keys; composite inventory keys must survive
  unwrapping and JDBC upsert.
- JDBC Sink cannot consume an arbitrary Debezium envelope without compatible converters and
  transforms. The current unwrap pattern is a starting point, not proof of delete support.
- Flink must read CDC/upsert state, not sum repeated inventory snapshots or app-side deltas.
- Control Center and `cp-server` carry Confluent licensing implications. They are local demo
  conveniences; lifecycle output must not imply that stopping containers ends cloud billing.
- ksqlDB is not part of the default architecture. An optional local profile runs sales
  analytics over `retailsync.cdc.*` (completed orders per category and store). It only reads CDC
  topics and writes `ksql.*` topics. Low-stock alerts stay in Flink.

The canonical architecture and ownership boundaries are in `docs/architecture.md`.

## 4. Data Contracts

- Environment configuration is loaded from `.env`; committed templates contain placeholders
  only. Connector passwords are passed through environment/config providers, never committed.
- Project-owned resources use the `retailsync` prefix in new work. Existing `retail-*` and
  `inventory.*` names remain during migration and must be explicitly mapped before deletion.
- Health contracts: Compose health for containers, Kafka Connect `/connectors/*/status`,
  Flink `/jobs/overview`, and PostgreSQL `pg_isready`.
- Lifecycle commands and exit codes are operator-facing contracts: non-zero means a requested
  component failed validation or could not be inspected.

## 5. Implementation Tasks

- [x] Inventory the current repository and classify reusable/retired components.
- [x] Select local self-managed Confluent Platform + Apache Flink as the baseline.
- [x] Establish the five primary specifications and shared references.
- [x] Add `provision.sh`, `deploy.sh`, `status.sh`, and `destroy.sh` lifecycle entry points.
- [x] Guard legacy connector/Flink deployment so it cannot be mistaken for the target pipeline.
- [x] Add an official-client Python smoke test using AdminClient, Producer, and Consumer.
- [x] Pin downloaded Flink JAR checksums and automate their acquisition.
- [ ] Remove ksqlDB and the Kafka command bus only with SPEC-002/004 replacement tests.
- [ ] Consolidate root Compose files after validating the compatibility wrapper on Linux/WSL.
- [ ] Decide whether the final local broker uses Confluent Server or a community Kafka image.

## 6. Acceptance Criteria & Tests

- `docker compose -f infrastructure/docker-compose.yml config` resolves successfully.
- `bash -n infrastructure/scripts/*.sh` passes.
- Re-running provision/deploy does not duplicate topics or connectors.
- Status reports unavailable services without destructive side effects.
- Destroy dry-run lists exact project resources and performs no deletion.
- Default destroy preserves named volumes; volume deletion requires an explicit flag and phrase.
- Existing unit tests remain green.

## 7. Dependencies & Constraints

Docker Compose 2+, Bash, curl, and Docker are required. `jq` is required by the legacy
connector/Flink deployment scripts and must be checked before those paths run. Terraform is
not required for the local baseline. No cloud login or cloud resource is required.

Repository changes must preserve existing uncommitted work. Persistent data and non-project
containers are outside the lifecycle scripts' deletion scope.

## 8. Status & Open Decisions

**Status:** Foundation drafted; lifecycle wrappers implemented but full live-stack validation
depends on Docker services and downloaded Flink connector JARs.

- D-001: Keep licensed `cp-server`/Control Center for the demo, or switch to a community local
  broker and make Control Center optional?
- D-002: Use Avro for every CDC topic (preferred) or JSON for easier local inspection?
- D-003: Materialize derived topics with JDBC Sink (preferred if changelog compatibility is
  verified) or a minimal idempotent writer?
- D-004: Final deletion semantics: hard delete with tombstones (preferred) or soft delete?
