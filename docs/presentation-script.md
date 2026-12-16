# RetailSync — Presentation Script

> **Repository scope:** The `confluent/` deployment bundle is maintained separately and is not included in a GitHub clone. Commands and file references below that use it require a compatible local copy. Resource IDs and verification results describe the reference deployment. See [documentation scope](README.md).

> **Total runtime:** ~15 minutes  
> **Audience:** Technical stakeholders, architects, or engineers  
> **Purpose:** Demonstrate a hybrid real-time Confluent CDC architecture on a retail use case

---

## Before You Start (15 min before the audience arrives)

Run these in separate terminals and leave them open:

```powershell
# Terminal 1 — keep the replenishment loop alive
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance

# Terminal 2 — confirm Flink statements are healthy (expect 3 × RUNNING)
.\.venv\Scripts\python.exe confluent/scripts/deploy_flink_cloud.py status

# Terminal 3 — warm the pipeline so Stream Lineage has data to show
.\scripts\demo_warmup.ps1 -Loop -IntervalSeconds 20
```

Open these four tabs and leave them ready:

| Tab | URL |
|---|---|
| **Tab 1** — Admin demo page | `http://localhost:8000/admin` |
| **Tab 2** — Declared lineage diagram | `docs/data-lineage.md` rendered in GitHub/editor preview |
| **Tab 3** — Stream Lineage | Confluent Cloud Console → environment `env-rgnp6k` → cluster `lkc-816599m` → **Stream Lineage** |
| **Tab 4** — Grafana | `http://localhost:3000` → dashboard **"RetailSync - Confluent pipeline"** |

In Stream Lineage, set the time window to the shortest range that still shows nodes, and pre-expand one topic so the graph isn't collapsed when you switch to it live.

---

## Opening (1 min)

> "The question we're answering today is: how do you keep a transactional API fast and
> available while still feeding real-time analytics, a read replica, automated alerts, and
> a replenishment loop — all from a single write?"
>
> "The answer is Change Data Capture. The API never waits for Kafka. It commits to its own
> database, and everything else is derived from the commit log. That's what RetailSync shows."

---

## Screen 1 — Admin Page: One change, three copies (3 min)

**Switch to Tab 1** (`http://localhost:8000/admin`)

> "This is our demo control panel. The three columns you see — Source, Replica, Flink — are
> three independent copies of the same inventory number. The only writer is the API on the
> left. Let me show you what happens when it makes a change."

1. **Pick store `HCM-01`**, choose **Sell**, place an order on any product.

   > "I just wrote one transaction to the source PostgreSQL database. The API returned a 200
   > immediately. It did not wait for Kafka, connectors, or Flink."

2. **Watch the three columns converge** in the Operation history panel.

   > "The Source column is what the API committed. The Replica column is Debezium reading the
   > WAL, publishing an Avro envelope to Kafka, and the JDBC Sink writing it to a second
   > PostgreSQL database. The Flink column is a streaming SQL job reading those same CDC
   > records and materialising a computed availability view.
   >
   > Three separate consumers, all from the same change log — none of them in the write path."

3. **Show the lag timestamps** in Operation history.

   > "These numbers are commit-to-visible latency measured from the browser clock.
   > Sub-second for the replica; a little more for Flink because it has to aggregate. This
   > is eventual consistency you can actually see and measure."

4. **Optional — trigger replenishment** (if stock is close to threshold):
   Click **Sell** enough times to cross the low-stock line.

   > "When a store falls to its threshold, Flink's replenishment job emits a request to the
   > `replenishment.requests` topic. The consumer process picks it up and sends only the store
   > and product to `POST /api/replenishment/requests`. The backend recomputes the quantity from
   > current stock, opens a transfer, and the consumer ships and receives it automatically.
   > Watch the balance come back — driven entirely by data, not by polling or scheduling."

**Key line to deliver:**
> "Writes only touch the source database. Everything else is derived from the change log."

---

## Screen 2 — Declared Lineage: The map (2 min)

**Switch to Tab 2** (data-lineage.md pipeline overview diagram)

> "Before I show you what the cluster observed, let me show you what the system is
> configured to do. This diagram is generated directly from the connector configs, Flink
> SQL, and the backend routers. It cannot drift silently — there's a CI check for that."

Walk the diagram left to right:

1. **Source PostgreSQL** → WAL (pgoutput)
2. **Two Debezium connectors** — `retailsync-debezium-reference` for catalog data
   (products, stores, customers, categories) and `retailsync-debezium-transactions` for
   transactional data (orders, returns, restocks, transfers, inventory balances)
3. **`retailsync.cdc.*` topics** — Avro envelopes with full before/after state
4. **Three Flink Cloud statements**:
   - `retailsync-inventory-availability` → `inventory.availability`
   - `retailsync-low-stock-alerts` → `inventory.low_stock_alerts`
   - `retailsync-replenishment-requests` → `replenishment.requests`
5. **JDBC Sink connectors** — upsert each CDC topic row-for-row into the replica
6. **Two serving sink connectors** — materialise Flink outputs into serving tables
7. **Replica + serving PostgreSQL** — read by the derived-read endpoints

> "Notice that Postgres and the API appear here but not in Confluent's tooling. Confluent
> can observe what happens inside the cluster. This declared view covers what's outside it.
> Next screen shows the other half — what the cluster actually saw."

---

## Screen 3 — Stream Lineage: The proof (3 min)

**Switch to Tab 3** (Confluent Cloud Stream Lineage)

> "Stream Lineage draws edges only when records have flowed through them in the selected
> time window. These aren't config declarations — they are observations."

1. **Trigger one more sale** on the admin page (keep Tab 1 open in the background, or do it
   before switching).

2. **Click `retailsync.cdc.inventory_balances`** in the lineage graph and follow the arrows:
   - → Flink `retailsync-inventory-availability` → `inventory.availability`
   - → Flink `retailsync-low-stock-alerts` → `inventory.low_stock_alerts`
   - → Flink `retailsync-replenishment-requests` → `replenishment.requests`

   > "Three separate Flink statements fan out from the same CDC topic. Because Flink reads
   > a Kafka changelog, you can add a new consumer without touching the write path at all."

3. **Click an edge** between a Flink statement and an output topic to show throughput.

   > "This number is the message rate on that edge over the selected window."

4. **Click `replenishment.requests`** and show the consumer group
   `retailsync-replenishment-consumer`.

   > "This is the script running in my terminal. It has an acknowledged offset on the
   > topic — that's why the edge is solid. Without it, the edge would be missing or thin."

**If connector nodes show as `lcc-xxxxx` instead of a name:**
> "These connectors are Confluent managed connectors. Confluent assigns each one an ID
> (`lcc-xxxxx`) and derives the Kafka-level names from it: `connect-lcc-<id>` for the sink
> consumer group, `dlq-lcc-<id>` for its dead-letter topic, and `__debezium-heartbeat-<lcc-id>.*`
> for Debezium. Stream Lineage only draws Kafka entities, so it shows the ID, not our connector
> name, and these names cannot be renamed. The declared lineage on the previous screen shows
> the same connectors by their `retailsync-*` names."

**Connector ID map** (from `deploy_managed_connectors.py status`, all `RUNNING` on 2026-11-25):

| `lcc-` ID | Connector | Role | Kafka topic(s) |
|---|---|---|---|
| `lcc-3869x32` | `retailsync-debezium-reference` | Source (producer) | `retailsync.cdc.{categories,products,stores,customers}` |
| `lcc-nvp2j5v` | `retailsync-debezium-transactions` | Source (producer) | `retailsync.cdc.{inventory_balances,restocks,stock_transfers,sales_orders,sales_order_items,sales_returns,sales_return_items}` |
| `lcc-5738dp2` | `retailsync-jdbc-sink-categories` | Sink (consumer) | `retailsync.cdc.categories` |
| `lcc-6knd6v2` | `retailsync-jdbc-sink-customers` | Sink (consumer) | `retailsync.cdc.customers` |
| `lcc-o379vm9` | `retailsync-jdbc-sink-products` | Sink (consumer) | `retailsync.cdc.products` |
| `lcc-nv1opdz` | `retailsync-jdbc-sink-stores` | Sink (consumer) | `retailsync.cdc.stores` |
| `lcc-pgonxzk` | `retailsync-jdbc-sink-inventory-balances` | Sink (consumer) | `retailsync.cdc.inventory_balances` |
| `lcc-6knd6pj` | `retailsync-jdbc-sink-restocks` | Sink (consumer) | `retailsync.cdc.restocks` |
| `lcc-j52o7jw` | `retailsync-jdbc-sink-stock-transfers` | Sink (consumer) | `retailsync.cdc.stock_transfers` |
| `lcc-rrg7wx0` | `retailsync-jdbc-sink-sales-orders` | Sink (consumer) | `retailsync.cdc.sales_orders` |
| `lcc-22kw992` | `retailsync-jdbc-sink-sales-order-items` | Sink (consumer) | `retailsync.cdc.sales_order_items` |
| `lcc-9koxym5` | `retailsync-jdbc-sink-sales-returns` | Sink (consumer) | `retailsync.cdc.sales_returns` |
| `lcc-w70o8qj` | `retailsync-jdbc-sink-sales-return-items` | Sink (consumer) | `retailsync.cdc.sales_return_items` |
| `lcc-6k6m2y3` | `retailsync-serving-sink-inventory-availability` | Sink (consumer) | `inventory.availability` |
| `lcc-zmw0xk3` | `retailsync-serving-sink-low-stock-alerts` | Sink (consumer) | `inventory.low_stock_alerts` |

How to read it in Stream Lineage: a sink's consumer group is `connect-<lcc-id>` and its
dead-letter topic is `dlq-<lcc-id>`. For example, `connect-lcc-pgonxzk` is the JDBC sink that
writes `retailsync.cdc.inventory_balances` to the replica.

These IDs are assigned when a connector is created. If you tear down and recreate the
connectors (`scripts\teardown_cloud.ps1`, then `deploy_managed_connectors.py`), the IDs change.
Rerun `confluent login` and `deploy_managed_connectors.py status` to refresh this table.

**Key line to deliver:**
> "These edges only exist because records flowed through them in the last few minutes.
> This is the system proving its own behaviour."

---

## Screen 4 — Grafana: The health (2 min)

**Switch to Tab 4** (Grafana → RetailSync - Confluent pipeline)

> "Now for operational health. Grafana gives us three things at a glance."

Point at each panel in turn:

1. **Consumer lag** — Flink and JDBC Sink consumers.

   > "Lag tells you whether the downstream is keeping up. Spikes here are the first sign
   > of a backpressure problem before any user ever sees stale data."

2. **Flink statement status** — three rows, each should show RUNNING.

   > "If a Flink statement is in a restarting loop it shows up here immediately."

3. **Connector task status** — all tasks should be `RUNNING`.

   > "Debezium and JDBC Sink health in one place. A failed task here means CDC has stopped
   > flowing — the replica goes stale."

> "Cloud metrics have a few minutes of lag versus real time — the panels are accurate but
> not live. For true real-time connector status, the Kafka Connect API at port 8083 is
> polled directly by the status script."

---

## Wrap-up (1 min)

> "Let me summarise what you just saw:
>
> **One write path.** The FastAPI service commits to PostgreSQL and returns. It never
> touches Kafka.
>
> **Multiple derived consumers.** Debezium reads the commit log and publishes Avro
> envelopes. The replica, Flink analytics, and serving tables are all independent
> consumers of that same stream.
>
> **Closed-loop automation.** When stock crosses a threshold, Flink emits a replenishment
> request, the consumer calls the API, inventory rises, CDC propagates back — no
> human intervention.
>
> **Observable.** Declared lineage tells you what should happen. Stream Lineage shows what
> did happen. Grafana tells you whether it's healthy right now."

Pause for questions.

---

## Likely Questions and Answers

**Q: What happens if Kafka goes down?**
> The API keeps accepting writes. The source database is the authority. When Kafka recovers,
> Debezium resumes from the last confirmed LSN. No data is lost. The replica and Flink outputs
> will be stale during the outage, and the serving endpoints expose an `as_of` timestamp so
> callers can detect staleness.

**Q: How do you prevent duplicate events?**
> At-least-once delivery is assumed throughout. Correctness comes from stable primary keys and
> upsert sinks. The JDBC Sink upserts by Avro record key; Flink uses changelog-aware state.
> The replenishment consumer uses a deterministic idempotency key
> (`replen:{store}:{product}:{source_version}`) so a replay returns the original transfer
> rather than opening a second one. The backend also decides from current stock, not from the
> recommendation, and a partial unique index allows only one open transfer per store and product.

**Q: Why two Debezium connectors?**
> Reference data (products, stores, customers, categories) changes infrequently and doesn't
> need the same throughput budget as transactional data. Splitting them lets you tune
> snapshot strategy, parallelism, and topic retention independently without touching the
> transaction connector.

**Q: Can you add a new analytics consumer without touching the API?**
> Yes. Subscribe a new Flink statement or Kafka consumer to any `retailsync.cdc.*` topic.
> The API, the write path, and the existing consumers are unaffected.

**Q: What's Confluent Cloud Flink vs local Apache Flink?**
> The local stack uses Apache Flink 1.18 running in Docker. The Cloud profile runs the same
> business logic in Confluent Cloud for Apache Flink — different SQL dialect, different
> deployment, same CDC topics. Stream Lineage can link Cloud Flink statements; it cannot
> link self-managed Flink.

**Q: Is this production-ready?**
> This is a demonstration stack. The patterns — WAL-based CDC, Avro schemas, upsert sinks,
> Flink changelog processing — are production patterns. What's missing for production is
> proper secret management, TLS between all components, topic ACLs, Schema Registry
> compatibility policies, and a CI/CD pipeline for the Flink SQL.

---

## If Something Goes Wrong

| Symptom | Quick fix |
|---|---|
| Stream Lineage is empty or thin | Run `.\scripts\demo_warmup.ps1`, wait 90 seconds, widen the time window |
| `replenishment.requests` has no consumer node | Start `replenishment_consumer.py --auto-advance` in a new terminal |
| Sale returns `INSUFFICIENT_STOCK` | The warmup restocks every 3rd cycle; or run `bash scripts/demo.sh seed` |
| Grafana Cloud panels are empty | Cloud metrics have a few-minute lag; wait or see `docs/observability.md` |
| Connector shows as `lcc-xxxxx` in Stream Lineage | Expected: managed connector IDs cannot be renamed. Map IDs with `deploy_managed_connectors.py status` (needs `confluent login`) or show the declared lineage, which uses `retailsync-*` names |
| Admin page shows replica column as "not readable" | `SERVING_DB_URL` env var is not set; the demo still works, replica column reports unavailable |

---

## After the Demo

Stop the warmup loop and consumer with Ctrl+C.

> ⚠️ Confluent Cloud Flink statements and managed connectors accrue charges while running.
> See "Teardown and cost" in [`docs/confluent-cloud-setup.md`](confluent-cloud-setup.md).

```powershell
# Stop local Compose stack
docker compose -f docker-compose.yml -f docker-compose.confluent.yml down
```
