# SKU_Availability_Agent (watsonx Orchestrate)

One agent that answers "is product X in stock at store Y?" from the same data the RetailSync demo uses.
The agent queries Confluent Real-Time Context Engine (RTCE) through MCP.

```
Neon source -> Debezium -> retailsync.cdc.* -> Flink -> inventory.availability
                                                  |            |  managed JDBC sink
                                                  |            v
                                                  |      Neon TARGET: inventory_availability
                                                  v
              Flink job 05: join with products + stores
                                                  v
                       inventory.availability_enriched  (compacted topic, one row per store+product)
                                                  |  Lightning Table
                                                  v
                       Real-Time Context Engine (MCP)  <-  SKU_Availability_Agent
```

## Why `inventory.availability_enriched`

`inventory.availability` is keyed by UUIDs only, and a Lightning Table query runs on one table with no
joins. Flink job [`05_inventory_availability_enriched.sql`](../flink-cloud/05_inventory_availability_enriched.sql)
joins in `sku`, `product_name`, `store_code` and `store_name`, so the agent answers with one filter query.
No JDBC sink reads the new topic, so Neon, the API and the dashboard are unchanged.

## RTCE agent (`SKU_Availability_Agent`)

1. Deploy the Flink job (once): `python confluent/scripts/deploy_flink_cloud.py deploy --only 05_inventory_availability_enriched.sql`
2. Enable the Lightning Table (needs CloudClusterAdmin or ResourceOwner on the topic):
   `confluent rtce rtce-topic create --cloud aws --region ap-southeast-1 --topic-name inventory.availability_enriched`
3. Create a Confluent Cloud **Global** API key and set `RTCE_API_KEY` / `RTCE_API_SECRET` in the root `.env`.
4. Install the ADK (`pip install ibm-watsonx-orchestrate`, Python 3.11 to 3.13; this repo uses `.venv`) and log in
   (`orchestrate env add -n <name> -u <service instance URL> --type ibm_iam --activate`). Then:
   ```powershell
   powershell -ExecutionPolicy Bypass -File confluent/agents/deploy_rtce_agent.ps1
   ```

The script stores `Authorization=Basic <base64(key:secret)>` in a `key_value` connection (draft and live), adds the
remote MCP toolkit with `orchestrate toolkits add`, then imports and deploys the agent. The MCP endpoint is the
`server_url` in [`connections/confluent_rtce.yaml`](connections/confluent_rtce.yaml). It contains the org, environment
and cluster IDs of the current cluster, so update it if the cluster is recreated.

Tested on 2026-12-14 against a real instance: `RS-0034` at `HCM-01` returned 134, a low-stock SKU, an unknown SKU
(no record), a missing store (asks for it) and a name plus city question ("Kitchen Essential 082 in Hanoi").

Check the data without the agent:

```powershell
confluent lightning query --environment env-5n7pw2 --cluster lkc-22djm2y `
  --sql "SELECT sku, store_code, quantity, status FROM ``inventory.availability_enriched`` WHERE sku = 'RS-0034' AND store_code = 'HCM-01' LIMIT 1"
```

## Answers

`AVAILABLE`, low stock, out of stock (quantity <= 0) or no record for that store and product.
Credentials never live in these files.
