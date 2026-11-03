# SPEC-003 - Kafka CDC & Database Replication

## 1. Objective & Scope

Capture selected committed source tables with Debezium, publish governed Kafka topics, and
idempotently replicate them to a separate PostgreSQL database without involving Flink.

## 2. Functional Requirements

- Initial snapshots and subsequent INSERT/UPDATE/DELETE changes are captured.
- Products, stores, inventory, movements, orders, order items, returns, and return items are
  included; additional reference topics require justification.
- Connector restart/recovery preserves convergence and composite inventory keys.
- Derived serving tables are excluded from the Debezium publication.

## 3. Technical Design

Use PostgreSQL `pgoutput`, an explicit publication/table allowlist, Avro converters with Schema
Registry, Debezium unwrap only where the selected JDBC Sink contract supports it, and JDBC
upsert keyed by Kafka record key. New topics use `retailsync.cdc.<table>` and compaction where
the stream represents latest keyed state.

## 4. Data Contracts

Each topic contract must specify source table, key (including composite keys), value/envelope,
operation and delete fields, snapshot markers, partitions, cleanup policy, and compatibility.
The definitive table shapes come from `docs/data-model.md`.

## 5. Implementation Tasks

- [x] Create least-privilege replication and sink roles.
- [x] Replace `inventory.*` connector allowlists/routes with RetailSync tables/topics.
- [ ] Verify Avro key shape, unwrap behavior, tombstones, and JDBC hard deletes against a live stack.
- [x] Add connector deployment/status/cleanup and convergence checks.
- [x] Add snapshot, mutation, delete, restart, and duplicate-delivery tests.

## 6. Acceptance Criteria & Tests

Snapshot row counts match; source mutations appear in Kafka; replica converges; composite keys
upsert correctly; documented deletes work; restart introduces neither corruption nor duplicates;
and lifecycle scripts manage only project-owned connector/topic resources.

## 7. Dependencies & Constraints

Depends on SPEC-001 and the stable schema from SPEC-002. Cross-table ordering is not guaranteed;
consumers must rely on keys/state rather than global arrival order.

## 8. Status & Open Decisions

**Status:** Implemented; live-stack validation pending. Kafka retains the Avro Debezium envelope; JDBC sinks unwrap at the
consumer boundary, upsert by record key, and hard-delete tombstones. `categories` and
`customers` are included as justified references for target foreign-key convergence. The
executable Docker acceptance test remains opt-in via `RETAILSYNC_CDC_LIVE=1`.
