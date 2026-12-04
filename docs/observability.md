# Observability (Grafana + Prometheus)

Monitors the Confluent pipeline with Grafana dashboards backed by Prometheus. It is an
optional overlay: [`docker-compose.observability.yml`](../docker-compose.observability.yml).

| Source | How it is collected | Covers |
|---|---|---|
| End-to-end latency | [`scripts/e2e_validation.py`](../scripts/e2e_validation.py) pushes to a Prometheus Pushgateway (`127.0.0.1:9091`); Prometheus scrapes it | Commit to CDC, Flink, replica and serving API latency per scenario (last run) |
| Confluent Cloud Metrics API | Prometheus scrapes `api.telemetry.confluent.cloud/v2/metrics/cloud/export` every 1 min | Kafka cluster (throughput, consumer lag, retained bytes) and Flink compute pool (records in/out, pending records, statement status, errors) |
| Kafka Connect worker | Prometheus JMX exporter agent on `connect:9404` | Debezium source and JDBC sink rates, sink lag, put-batch time, connector/task status, task errors, worker task counts |

Grafana: <http://localhost:3000> (user `admin`). Prometheus: <http://localhost:9090>.
Both ports are bound to `127.0.0.1` only. The dashboard is **RetailSync - Confluent pipeline**
in the **Confluent** folder.

## Setup

1. In Confluent Cloud, create a **Cloud API key** (not the Kafka cluster key) for a service
   account with the **MetricsViewer** role.
2. Add to `infrastructure/.env` (git-ignored):

   ```
   CONFLUENT_CLUSTER_NAME=lkc-xxxxx
   CONFLUENT_FLINK_COMPUTE_POOL_ID=lfcp-xxxxx
   CONFLUENT_METRICS_API_KEY=...
   CONFLUENT_METRICS_API_SECRET=...
   GRAFANA_ADMIN_PASSWORD=...
   ```

3. Download the JMX exporter agent once (SHA-256 verified):

   ```powershell
   .\observability\scripts\get_jmx_agent.ps1
   ```

4. Start Connect plus the monitoring stack:

   ```powershell
   docker compose -p retailsync --env-file .env --env-file infrastructure/.env `
     -f docker-compose.yml -f docker-compose.confluent.yml -f docker-compose.cloud.yml `
     -f docker-compose.observability.yml `
     up -d connect postgres-source postgres-confluent-target prometheus grafana
   ```

   `-p retailsync` is required: without it Compose uses the folder name (`demo`) and
   conflicts with the existing `retail-*` containers.

The overlay adds `KAFKA_OPTS` to `connect`, so recreating that container is expected.

## End-to-end latency

Grafana cannot measure per-event sync latency from the Confluent metrics alone (they are
throughput, backlog and lag). `e2e_validation.py` already captures a timestamp at each stage;
pass `--pushgateway-url` (or set `RETAILSYNC_PUSHGATEWAY_URL`) to export them:

```powershell
python scripts/e2e_validation.py --pushgateway-url http://127.0.0.1:9091
```

Against Neon + Confluent Cloud the script needs the databases, Kafka and Schema Registry
settings in the environment. It does not read `.env` itself, and it defaults to the local
Postgres/Kafka. Use the project `.venv` (it has `confluent-kafka[avro]`, `authlib` and
`fastavro`; without them Flink latency is `not measured`):

```powershell
function Get-EnvVal($k) { ((Get-Content .env | Where-Object { $_ -match "^$k=" } | Select-Object -First 1) -split "=",2)[1].Trim().Trim('"') }
$env:RETAILSYNC_E2E_SOURCE_DB_URL = (Get-EnvVal SOURCE_DB_URL) -replace "^postgresql\+asyncpg://","postgresql://"
$env:RETAILSYNC_E2E_TARGET_DB_URL = Get-EnvVal DATABASE_URL_UNPOOLED
foreach ($k in "KAFKA_BOOTSTRAP","KAFKA_SECURITY_PROTOCOL","KAFKA_SASL_MECHANISM","KAFKA_SASL_USERNAME",
               "KAFKA_SASL_PASSWORD","SCHEMA_REGISTRY_URL","SCHEMA_REGISTRY_API_KEY","SCHEMA_REGISTRY_API_SECRET") {
  Set-Item "Env:$k" (Get-EnvVal $k) }
.\.venv\Scripts\python.exe scripts/e2e_validation.py --pushgateway-url http://127.0.0.1:9091
```

`--scenarios` takes a comma-separated list (for example `completed_sale,partial_return`).
Each run creates real orders on the Neon source and changes stock of store `HCM-01`.

The commit timestamp of a sale is the inventory row's `updated_at` written by
`POST /orders/{id}/complete`; the order is then `SHIPPING`, and `completed_at` only exists after
`/receive`.

Exported series, in seconds:

```
retailsync_e2e_latency_seconds{scenario, step, stage}
  stage = cdc_latency | replica_convergence | flink_latency | end_to_end_visibility
retailsync_e2e_last_run_timestamp_seconds
```

Open **Dashboards > RetailSync - Pipeline flow > 6. End-to-end latency**.

- Values are the **last run only**, not live traffic. The Pushgateway keeps them until the
  next push (a new push replaces the previous run's series).
- A stage that could not be timed is `not measured` in the evidence JSON and is **omitted**
  here, never exported as 0.
- Resolution is one poll interval (`--poll`, default 0.25s); see the header of
  `scripts/e2e_validation.py` for clock assumptions.
- Pushgateway is bound to `127.0.0.1` and has no authentication; do not expose it.
- A failed push prints a warning and does not change the run's exit code.

## Application metrics and benchmark

The API also exposes its own in-process counters (HTTP requests, business transactions and
failures, replenishment outcomes) at `GET /metrics` (Prometheus text) and `GET /metrics/json`;
see [`api-contracts.md`](api-contracts.md). They are not scraped by the bundled Prometheus
config; add a scrape job for `127.0.0.1:8000` if you want them in Grafana. Responses carry an
`X-Correlation-ID` header for tracing a request through the logs.

[`scripts/benchmark.py`](../scripts/benchmark.py) measures throughput, latency and correctness
against a running API and writes `<run_id>.json`, `<run_id>_metrics.csv` and
`<run_id>_summary.md` to `benchmark_results/`. Exit code is 0 only when no scenario failed.

```powershell
python scripts/benchmark.py --dry-run                                  # plan only
python scripts/benchmark.py --profile local --duration 5 --concurrency 4
python scripts/benchmark.py --scenarios baseline burst reconciliation
```

Scenarios: `baseline`, `sustained`, `burst`, `concurrent_sales`, `competing_stores_dc`,
`duplicate_recommendation_replay`, `consumer_restart`, `connector_recovery`,
`dc_inventory_fanout`, `reconciliation`. Run `--help` for `--api-url`, `--seed`,
`--rate-limit`, `--burst-intensity` and `--output-dir`.

## Verify

```powershell
# All three targets should be "up" (confluent-cloud needs a few minutes after a valid key).
(Invoke-RestMethod http://127.0.0.1:9090/api/v1/targets).data.activeTargets |
  ForEach-Object { "$($_.labels.job) $($_.health) $($_.lastError)" }
```

Then open <http://localhost:3000>, sign in as `admin`, and open **Dashboards > Confluent >
RetailSync - Confluent pipeline**.

## Notes

- The Metrics API reports one-minute data points and exposes the single latest point per
  scrape. Expect Cloud panels to lag real time by a few minutes.
- Cloud metrics are not retained by the API beyond 7 days; Prometheus retention here is 7 days.
- The Metrics API key and secret are passed to Prometheus as Docker secrets (files), not
  placed in the Prometheus config.
- Local Kafka/Schema Registry/Flink JMX is not wired up. The project runs against
  Confluent Cloud, where broker metrics come from the Metrics API.
- If `confluent-cloud` shows as down under **Status > Targets** in Prometheus, check the key
  has the MetricsViewer role.
