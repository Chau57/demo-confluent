# Confluent Pipeline (Phase 3)

Replicates `retail_source` (host `localhost:5432`) to `retail_confluent_target` (`localhost:5434`) via **Debezium CDC Source Connector → Apache Kafka → Confluent JDBC Sink Connector**, along with an **Apache Flink** real-time stream aggregation branch for stock availability and low-stock alerts.

---

## Architecture Overview

There are two deliberately separate ingestion roles:

- **FastAPI producer:** publishes transaction commands to
  `inventory.commands`; its processor commits the source transaction and emits
  validated facts to `inventory.events`.
- **Debezium source connector:** snapshots and tails PostgreSQL WAL for master
  data (`products`, `stores`, and customers) and persistence replication. JDBC
  Sink uses those CDC topics to maintain the comparison target.

Flink stock availability consumes `inventory.events`, not the Debezium movement
topic. This makes the real-time business-event path visible while retaining CDC
as a separate connector demonstration.

```
PostgreSQL Source (port 5432)
  WAL (logical, wal_level=logical)
    └── Replication Slot: debezium_slot (pgoutput)
          └── Publication: debezium_pub (ALL TABLES)
                └── Debezium PostgreSQL CDC Source Connector
                      │  publishes Avro/JSON events
                      ▼
              Kafka Topics (Confluent Platform / Cloud)
        ┌────────────────────────────────────────────────────────┐
        │  inventory.products                                    │
        │  inventory.stores                                      │
        │  inventory.inventory_balances                          │
        │  inventory.inventory_movements  ──────────► Flink SQL  │
        │  inventory.availability (Flink view)                   │
        │  inventory.alerts       (Flink alerts)                 │
        └────────────────────────────────────────────────────────┘
                      │  (inventory.* except alerts/availability)
                      ▼
              JDBC Sink Connectors (upsert mode)
                      │
                      ▼
              PostgreSQL Confluent Target (port 5434)
```

---

## Directory Structure

```text
confluent/
├── README.md                          # This documentation
├── 01_source_replication_user.sql     # Debezium replication role & permissions (source DB)
├── 02_target_write_user.sql           # Confluent target write user & permissions
├── verify_prerequisites.sql           # Verification SQL for source DB & roles
├── verify_replication.sql             # Content checksum and count comparisons
├── run_replication_tests.ps1          # Live replication and recovery test suite
├── connectors/
│   ├── debezium-source.json           # Debezium PostgreSQL Source Connector config
│   ├── jdbc-sink-products.json        # JDBC Sink for products table
│   ├── jdbc-sink-stores.json          # JDBC Sink for stores table
│   ├── jdbc-sink-balances.json        # JDBC Sink for inventory_balances table
│   └── jdbc-sink-movements.json       # JDBC Sink for inventory_movements table
├── flink/
│   ├── stock_availability.sql         # Flink SQL: SUM(quantity_delta) per store+product
│   └── low_stock_alerts.sql           # Flink SQL: Low-stock & stock-recovered alerts
└── scripts/
    ├── requirements.txt               # Python dependencies for bootstrap producer
    ├── bootstrap_flink.py             # Publishes opening balances to inventory.opening_balances.v2
    ├── register_connectors.sh         # Linux/Mac bash connector registration
    ├── register_connectors.ps1        # Windows PowerShell connector registration
    ├── deploy_flink_jobs.sh           # Linux/Mac Flink SQL jobs deployer
    ├── deploy_flink_jobs.ps1          # Windows Flink SQL jobs deployer
    ├── verify_prerequisites.sh        # Bash prerequisites verification
    └── verify_confluent.sh            # Status and topics verification
```

---

## Quick Start (Local Confluent Platform)

### 1. Environment & Database Configuration

Copy `.env.example` to `.env` and set passwords:

```bash
DEBEZIUM_PASS=retail_pass
CDC_CONFLUENT_WRITER_PASS=retail_pass
KAFKA_BOOTSTRAP=localhost:9092
SCHEMA_REGISTRY_URL=http://localhost:8081
```

Apply database roles and triggers:

```powershell
# 1. Target lag column + trigger
Get-Content db/migrations/002_target_replicated_at.sql -Raw | docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target -v ON_ERROR_STOP=1

# 2. Source Debezium replication role
Get-Content confluent/01_source_replication_user.sql -Raw | docker exec -i retail-source-db psql -U retail_user -d retail_source -v ON_ERROR_STOP=1 -v debezium_pass="$env:DEBEZIUM_PASS"

# 3. Confluent Target writer role
Get-Content confluent/02_target_write_user.sql -Raw | docker exec -i retail-confluent-target-db psql -U retail_user -d retail_confluent_target -v ON_ERROR_STOP=1 -v cdc_pass="$env:CDC_CONFLUENT_WRITER_PASS"

# 4. Verify source prerequisites
Get-Content confluent/verify_prerequisites.sql -Raw | docker exec -i retail-source-db psql -U retail_user -d retail_source
```

### 2. Start Kafka, Connect, and Flink Services

Flink needs the Kafka and Avro connector jars (not in the stock image, gitignored). Download them once:

```powershell
New-Item -ItemType Directory -Force confluent\flink\lib | Out-Null
Invoke-WebRequest -OutFile confluent\flink\lib\flink-sql-connector-kafka-3.1.0-1.18.jar https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar
Invoke-WebRequest -OutFile confluent\flink\lib\flink-sql-avro-confluent-registry-1.18.1.jar https://repo1.maven.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/1.18.1/flink-sql-avro-confluent-registry-1.18.1.jar
```

```bash
docker compose -f docker-compose.yml -f docker-compose.confluent.yml up -d
```

Service Endpoints:
- Kafka Broker: `localhost:9092` (host) / `kafka:29092` (internal)
- Schema Registry: `http://localhost:8081`
- Kafka Connect REST API: `http://localhost:8083`
- Flink JobManager Web UI: `http://localhost:8082`

### 3. Register Connectors

```powershell
# Windows
.\confluent\scripts\register_connectors.ps1

# Linux / macOS
./confluent/scripts/register_connectors.sh
```

Debezium will perform an **initial snapshot** of all four tables, streaming baseline rows to Kafka topics. The JDBC Sink connectors will replicate and upsert them into `retail_confluent_target`.

Notes (needed for this to work):
- JDBC sink URLs end in `?stringtype=unspecified` so PostgreSQL accepts Avro strings for `uuid`, enum, `timestamptz` and `numeric` columns.
- `debezium-source.json` uses `delete.handling.mode=none` (Debezium 2.5.4 rejects `tombstone`) and `publication.autocreate.mode=disabled`; the publication `debezium_pub` is created by `01_source_replication_user.sql`.

### 4. Seed Flink with Opening Balances

Run the bootstrap producer **once**, before deploying the Flink jobs. It
publishes the current source quantity per store/product to the JSON topic
`inventory.opening_balances.v2`. Future deltas come from FastAPI business facts
in `inventory.events`. The script refuses to run if the opening topic already
has records.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r confluent/scripts/requirements.txt
.\.venv\Scripts\python confluent/scripts/bootstrap_flink.py
```

### 5. Deploy Flink SQL Jobs

```powershell
# Windows
.\confluent\scripts\deploy_flink_jobs.ps1

# Linux / macOS
./confluent/scripts/deploy_flink_jobs.sh
```

---

## Confluent Cloud Alternative

When using **Confluent Cloud**:
1. Create a Kafka cluster and Schema Registry in your Confluent Cloud environment.
2. In Confluent Cloud Connectors UI:
   - Launch **PostgreSQL CDC Source (Debezium)** pointing to your public or peered source database.
   - Launch **PostgreSQL Sink (JDBC)** pointing to your confluent target database.
3. In Confluent Cloud Flink workspace:
   - Run SQL queries from `confluent/flink/stock_availability.sql` and `confluent/flink/low_stock_alerts.sql`.

---

## Live Replication & Automated Test Suite

Run the automated test runner:

```powershell
.\confluent\run_replication_tests.ps1 -Test preflight    # Debezium slot active, row counts 200/3/600, checksums match
.\confluent\run_replication_tests.ps1 -Test sell         # Single unit sell mutation & lag check
.\confluent\run_replication_tests.ps1 -Test restock      # Restock mutation & lag check
.\confluent\run_replication_tests.ps1 -Test transfer     # Multi-store transfer mutation
.\confluent\run_replication_tests.ps1 -Test dml          # INSERT, UPDATE, DELETE replication via CDC
.\confluent\run_replication_tests.ps1 -Test alerts       # Low-stock alert trigger check
.\confluent\run_replication_tests.ps1 -Test outage-sells # Connector pause + 10 mutations
.\confluent\run_replication_tests.ps1 -Test outage-verify# Connector resume + convergence validation
.\confluent\run_replication_tests.ps1 -Test final        # Full fleet sync verification across 600 rows
.\confluent\run_replication_tests.ps1 -Test all          # Complete verification suite
```

---

## Verification & Test Results

Measured on 2026-10-22, local Docker Desktop, via `run_replication_tests.ps1` (single transactions, no load).

| Test | Acceptance criteria | Observed | Result |
|---|---|---|---|
| Initial snapshot | Target 200 products / 3 stores / 600 balances | 200 / 3 / 600 (+140 movements) | PASS |
| Content checksums | Source and target `verify_replication.sql` identical | identical | PASS |
| Sell | Matches in < 10 s, `lag_ms` < 5000 | 0.85 s, `lag_ms` 707 | PASS |
| Restock | same | 0.45 s, `lag_ms` 256 | PASS |
| Transfer | Both rows match | 0.22 s / 0 s, `lag_ms` 190 | PASS |
| INSERT / UPDATE / DELETE | Replicated in < 10 s | 0.53 s / 0.47 s / 0.89 s | PASS |
| Flink `available_quantity` | Equals `inventory_balances.quantity` for 600 pairs | 0 mismatches, also after live sells and pause/resume | PASS |
| Flink `low_stock` alert | Event with store, product, qty, threshold | sell to 19 → `low_stock`, qty 19, threshold 20 | PASS |
| Flink `stock_recovered` | Event after restock into 20–25 | restock 18 → 23 → `stock_recovered`, qty 23 | PASS |
| Alert latency | < 5 s | not timed | NOT MEASURED |
| Connector pause/resume | 10 sells applied once after resume | 10 of 10, slowest 0.67 s, checksums identical | PASS |
| Fleet sync | `in_sync` after 15 s idle | 600 of 600 | PASS |

Known limitation: `inventory.alerts` is an upsert topic. When a row leaves the alert filter (quantity above 25), Flink writes a tombstone (null value) for that key; consumers must handle null values.

Not run: `register_connectors.sh`, `deploy_flink_jobs.sh`, `scripts/verify_prerequisites.sh`, `scripts/verify_confluent.sh` (Windows host; only the PowerShell/SQL variants were exercised).
