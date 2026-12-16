# Demo runbook: showing the whole pipeline

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

Stream Lineage in Confluent Cloud is drawn from **observed** produce and consume activity.
A topic or connector with no recent traffic shows up thin or not at all. So the demo has two
parts: warm the pipeline up first, then walk four screens in a fixed order.

The Mermaid diagrams in [`data-lineage.md`](data-lineage.md) are **declared** lineage from the
configs. They cover Postgres and the API, which Stream Lineage cannot draw. The two views
complement each other; say which one you are showing.

## 1. Before the demo (15 minutes ahead)

### Start and check

```powershell
python scripts/replenishment_consumer.py --auto-advance      # keep running in its own terminal
python confluent/scripts/deploy_flink_cloud.py status         # 3 statements RUNNING
python confluent/scripts/deploy_managed_connectors.py status  # only if you use managed connectors
```

- The consumer gives `replenishment.requests` a reader. Without it the topic is a dead end in
  the lineage and the "Findings" section of `data-lineage.md` flags it.
- `--auto-advance` ships and receives each transfer, which closes the loop on stage:
  stock rises, CDC fires, Flink retracts the request.
- Check the backend: `Invoke-RestMethod http://localhost:8000/health` returns `status: ok`.

### Warm up

```powershell
.\scripts\demo_warmup.ps1                                   # 6 cycles, about 2 minutes
.\scripts\demo_warmup.ps1 -Loop -IntervalSeconds 20         # keep running during the demo
```

Each cycle goes through the real FastAPI write path. Every node gets traffic:

| Action in the script | Source table | Lights up in lineage |
|---|---|---|
| Sale (create + complete) | `sales_orders`, `sales_order_items`, `inventory_balances` | `debezium-transactions`, CDC topics, all 3 Flink statements, serving topics, sinks |
| Return (every 2nd cycle) | `sales_returns`, `sales_return_items` | returns only |
| Restock at DC + transfer to store (every 3rd) | `restocks`, `stock_transfers`, `inventory_balances` | `inventory.availability`, alerts |
| Transfer DC to store (every 5th) | `stock_transfers`, `inventory_balances` | `stock_transfers` branch, `replenishment.requests` retraction |
| Reference touch (cycle 1, then every 4th) | `categories`, `products`, `stores`, `customers` | `debezium-reference` branch |

Notes:

- The reference touch runs `UPDATE ... SET col = col` through `docker exec` on
  `retail-source-db`. It writes WAL records without changing business data. The API has no
  write endpoint for reference data. Use `-SkipReference` if you have no Docker access.
- Transfers always run from the distribution center `DC-HCM` to the store, because the API
  rejects any other source.
- Wait 1 to 2 minutes after the first run. Stream Lineage and the Cloud metrics lag.

### Open these tabs beforehand

| # | Tab | URL |
|---|---|---|
| 1 | Admin demo page | <http://localhost:8000/admin> |
| 2 | `data-lineage.md` rendered (Pipeline overview) | in your editor or GitHub preview |
| 3 | Stream Lineage | Cloud Console, environment `env-rgnp6k`, cluster `lkc-816599m`, **Stream Lineage** |
| 4 | Grafana, "RetailSync - Confluent pipeline" | <http://localhost:3000> (see [`observability.md`](observability.md)) |

In Stream Lineage, set the time window to the shortest range that still shows the nodes, and
select a topic once so the graph is expanded before you start.

## 2. Walkthrough (about 10 minutes)

### Screen 1: Admin page, the business story (3 min)

Open `/admin`: "Make one change. Watch it arrive three times."

1. Pick store `HCM-01`, choose **Sell**, place an order.
2. Watch **Source vs replica vs Flink**: the row turns in sync in all three copies.
3. Show **Operation history** for the measured delay from commit to each copy.
4. Optional, replenishment: **1 · Sell down to threshold**. Flink emits a request, the
   consumer opens a transfer, and the timeline advances.

Say: "Writes only touch the source database. Everything else is derived from the change log."

### Screen 2: Declared lineage, the map (2 min)

Show **Pipeline overview** in [`data-lineage.md`](data-lineage.md).

Walk it left to right: Source PostgreSQL, Debezium, `retailsync.cdc.*`, Flink statements,
serving topics, sink connectors, replica and serving PostgreSQL, read endpoints.

Say: "This is what the configs declare. It includes Postgres and the API, which Kafka tooling
cannot see. Next I show the same flow as the cluster actually observed it."

### Screen 3: Stream Lineage, the proof (3 min)

1. Run one more sale on the admin page.
2. In Stream Lineage, click `retailsync.cdc.inventory_balances` and follow the arrows through
   the Flink statements to `inventory.availability` and `inventory.low_stock_alerts`.
3. Click an edge to show throughput.
4. Click `replenishment.requests` to show the consumer group `retailsync-replenishment-consumer`.

Say: "These edges only exist because records flowed in the last few minutes."

If connector nodes are missing, the connectors are self-managed and appear only as anonymous
clients. Explain that, and point to the connector rows in the declared lineage. Fully managed
connectors give full nodes; see [`confluent-cloud-setup.md`](confluent-cloud-setup.md).

### Screen 4: Grafana, the health (2 min)

Open **RetailSync - Confluent pipeline**. Point at consumer lag, Flink statement status,
and connector task status. Cloud panels lag real time by a few minutes, so say so before
anyone asks.

## 3. If something is missing

| Symptom | Cause | Fix |
|---|---|---|
| Stream Lineage empty or partial | No recent traffic | Run `demo_warmup.ps1 -Loop`, wait 2 minutes, widen the time window |
| `debezium-reference` branch missing | Reference tables rarely change | Run the warm-up without `-SkipReference` |
| `replenishment.requests` has no reader | Consumer not running | Start `replenishment_consumer.py --auto-advance` |
| Connector nodes missing | Self-managed connectors | Expected; use declared lineage, or deploy managed connectors |
| Grafana Cloud panels empty | Metrics API key or lag | See Notes in [`observability.md`](observability.md) |
| Sale returns `INSUFFICIENT_STOCK` | Stock sold down | Warm-up restocks every 3rd cycle; or run `scripts/demo.sh seed` |
| Warm-up reports 422 or 404 | Wrong store code or missing seed | `scripts/demo.sh seed`, or `-StoreCode` |

## 4. After the demo

Stop the loop with Ctrl+C. Cloud Flink and connectors bill while running. See "Teardown and
cost" in [`confluent-cloud-setup.md`](confluent-cloud-setup.md).
