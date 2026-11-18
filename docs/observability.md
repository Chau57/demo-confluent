# Observability (Grafana + Prometheus)

Monitors the Confluent pipeline with Grafana dashboards backed by Prometheus. It is an
optional overlay: [`docker-compose.observability.yml`](../docker-compose.observability.yml).

| Source | How it is collected | Covers |
|---|---|---|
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
- Local Kafka/Schema Registry/ksqlDB/Flink JMX is not wired up. The project runs against
  Confluent Cloud, where broker metrics come from the Metrics API.
- If `confluent-cloud` shows as down under **Status > Targets** in Prometheus, check the key
  has the MetricsViewer role.
