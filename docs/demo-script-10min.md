# Kịch bản demo Confluent Cloud (10 phút)

> **Sản phẩm trọng tâm:** Confluent Cloud. Neon Postgres, FastAPI và watsonx Orchestrate chỉ là nguồn dữ liệu và nơi tiêu thụ.
> **Thông điệp:** Confluent Cloud biến database giao dịch thành dòng sự kiện thời gian thực, xử lý bằng Flink, quản trị bằng Schema Registry, nhìn thấy bằng Stream Lineage, và cấp ngữ cảnh cho AI agent qua Real-Time Context Engine.
> **Tham chiếu:** [`demo-runbook.md`](demo-runbook.md), [`presentation-script.md`](presentation-script.md), [`../confluent/agents/README.md`](../confluent/agents/README.md)

## Sản phẩm Confluent được trình bày

| # | Sản phẩm Confluent | Vai trò trong demo |
|---|---|---|
| 1 | Managed Connectors: Debezium Postgres CDC Source | Bắt thay đổi từ Neon, không viết code |
| 2 | Kafka cluster (Basic, `ap-southeast-1`) | Lưu và phân phối 17 topic |
| 3 | Stream Governance: Schema Registry | Avro, 45 subject, tương thích BACKWARD |
| 4 | Managed Connectors: JDBC Sink | Ghi topic vào Neon target |
| 5 | Confluent Cloud for Apache Flink | Tính tồn kho, cảnh báo, bổ sung hàng bằng SQL |
| 6 | Stream Lineage | Chứng minh luồng dữ liệu thực tế |
| 7 | Real-Time Context Engine (Lightning Table + MCP) | Cấp dữ liệu streaming cho AI agent |

## Phân bổ thời gian

| Phần | Nội dung | Phút | Màn hình chính |
|---|---|---|---|
| 0 | Mở đầu | 0:45 | Slide / sơ đồ README |
| 1 | Tạo sự kiện nguồn | 0:45 | `/admin` |
| 2 | Debezium CDC + Kafka topic | 1:45 | Console: Connectors, Topics |
| 3 | Schema Registry (Stream Governance) | 0:45 | Console: Schema Registry |
| 4 | Flink SQL | 2:00 | Console: Flink |
| 5 | Stream Lineage | 1:30 | Console: Stream Lineage |
| 6 | Real-Time Context Engine + AI agent | 1:30 | Lightning Table + Orchestrate |
| 7 | Chốt | 0:30 | - |

---

## Chuẩn bị (trước 15 phút)

```powershell
# Terminal 1: vòng lặp bổ sung hàng (consumer của replenishment.requests)
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance

# Terminal 2: kiểm tra trạng thái trên Confluent
.\.venv\Scripts\python.exe confluent/scripts/deploy_flink_cloud.py status
.\.venv\Scripts\python.exe confluent/scripts/deploy_managed_connectors.py status   # kỳ vọng 15 connector RUNNING

# Terminal 3: tạo lưu lượng để Stream Lineage có dữ liệu
.\scripts\demo_warmup.ps1 -Loop -IntervalSeconds 20
```

Kiểm tra API: `Invoke-RestMethod http://127.0.0.1:8000/health` phải trả `status: ok`. Nếu chưa chạy:
`.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000`

**Tab trình duyệt, mở sẵn theo thứ tự:**

| Tab | Nội dung |
|---|---|
| 1 | `http://127.0.0.1:8000/admin` |
| 2 | Confluent Cloud, environment `inventory` (`env-5n7pw2`), cluster `retailsync` (`lkc-22djm2y`), **Connectors** |
| 3 | Cùng cluster, **Topics** → `retailsync.cdc.inventory_balances` → Messages |
| 4 | Cùng environment, **Schema Registry** → Subjects |
| 5 | **Flink** → Statements (compute pool `retailsync-pool`) |
| 6 | **Stream Lineage** (khoảng thời gian ngắn nhất vẫn thấy node, click sẵn một topic) |
| 7 | watsonx Orchestrate: chat với `SKU_Availability_Agent` |

Chọn sẵn một SKU: `RS-0034` tại `HCM-01` (lần test 2026-12-14 trả về tồn kho 134). Kiểm tra trước rằng tồn kho còn.

---

## 0. Mở đầu (0:45)

**Màn hình:** sơ đồ trong `README.md`.

> "Hầu hết hệ thống bán lẻ có một database giao dịch, và mọi bộ phận khác phải tự kéo dữ liệu bằng batch hoặc ETL. Hôm nay mình trình bày cách Confluent Cloud biến chính database đó thành một dòng sự kiện thời gian thực: bắt thay đổi bằng connector managed, lưu trên Kafka, xử lý bằng Flink SQL, quản trị bằng Schema Registry, và cấp cho cả AI agent. Mình không viết dòng code Kafka nào trong luồng này."

---

## 1. Tạo sự kiện nguồn (0:45)

**Màn hình:** Tab 1 `/admin`.

1. Chọn cửa hàng `HCM-01`, **Sell**, đặt một đơn.

> "Mình vừa ghi một giao dịch vào Postgres. Ứng dụng không biết Kafka tồn tại. Từ đây mọi thứ do Confluent đảm nhận."

2. Giữ Tab 1 mở; nó sẽ cho thấy ba bản sao (source, replica, Flink) đồng bộ trong vài giây. Sẽ quay lại ở phần 4.

---

## 2. Debezium CDC và Kafka topic (1:45)

**Màn hình:** Tab 2 rồi Tab 3.

**Connectors:**

> "15 connector managed, tất cả RUNNING: 2 Debezium source, 11 JDBC sink cho replica, 2 sink phục vụ. Không phải tự dựng Kafka Connect, không vá lỗi, không quản worker."

Mở `retailsync-debezium-transactions`: chỉ ra Tasks `RUNNING`, danh sách bảng, output format Avro.

> "Debezium đọc WAL của Neon qua logical replication. Mình tách hai connector: `reference` cho dữ liệu ít đổi (sản phẩm, cửa hàng), `transactions` cho đơn hàng, chuyển kho, tồn kho, để chỉnh độc lập."

**Topics:** mở `retailsync.cdc.inventory_balances` → **Messages**.

> "Đây là bản ghi của đúng giao dịch vừa bán: có `before`, `after`, loại thao tác và vị trí LSN. 17 topic trên cluster Basic, 11 topic `retailsync.cdc.*` do connector tự tạo."

---

## 3. Schema Registry, Stream Governance (0:45)

**Màn hình:** Tab 4.

Mở subject `retailsync.cdc.inventory_balances-value`: chỉ ra schema Avro và compatibility `BACKWARD`.

> "Mọi topic có schema Avro, 45 subject, tương thích BACKWARD. Khi bảng nguồn đổi cột, schema tiến hóa có kiểm soát và các consumer cũ không vỡ. Đây là phần Stream Governance Essentials."

---

## 4. Flink SQL (2:00)

**Màn hình:** Tab 5.

> "Bốn statement Flink chạy trên compute pool tối đa 5 CFU, hoàn toàn serverless, viết bằng SQL."

Mở lần lượt, chỉ vào SQL và trạng thái RUNNING:

| Statement | Việc làm | Topic đầu ra |
|---|---|---|
| `retailsync-inventory-availability` | Tính tồn khả dụng từ changelog | `inventory.availability` |
| `retailsync-low-stock-alerts` | Phát hiện dưới ngưỡng | `inventory.low_stock_alerts` |
| `retailsync-replenishment-requests` | Phát yêu cầu bổ sung | `replenishment.requests` |
| `retailsync-inventory-availability-enriched` | Join tên sản phẩm và cửa hàng | `inventory.availability_enriched` |

> "Ba statement đầu cùng đọc một topic CDC. Thêm một logic mới chỉ là thêm một statement, không đụng vào ứng dụng."

**Quay lại Tab 1 `/admin` (30 giây):** chỉ cột Flink đã đồng bộ và độ trễ trong **Operation history**.

> "Từ lúc commit đến lúc Flink tính xong là vài giây, đo thật từ trình duyệt."

**Tùy chọn (nếu còn thời gian):** bấm **1 · Sell down to threshold**. Terminal 1 nhận bản ghi từ `replenishment.requests`, tạo phiếu chuyển kho, tồn kho tăng lại, CDC báo ngược cho Flink và yêu cầu tự rút. Vòng lặp khép kín, không cron, không polling.

---

## 5. Stream Lineage (1:30)

**Màn hình:** Tab 6.

> "Stream Lineage chỉ vẽ cạnh khi có bản ghi chạy qua trong khoảng thời gian đã chọn. Đây là quan sát thực tế, không phải sơ đồ vẽ tay."

1. Click `retailsync.cdc.inventory_balances`, đi theo mũi tên qua Flink đến `inventory.availability` và `inventory.low_stock_alerts`.
2. Click một cạnh để xem throughput.
3. Click `replenishment.requests` để thấy consumer group `retailsync-replenishment-consumer`.

Nếu node connector hiện `lcc-xxxxx`:
> "Connector managed có ID `lcc-...` do Confluent gán, nên Stream Lineage hiện ID. Tên `retailsync-*` thấy ở trang Connectors."

---

## 6. Real-Time Context Engine và AI agent (1:30)

**Màn hình:** Tab 7.

> "Phần cuối: dữ liệu streaming này cấp ngữ cảnh cho AI. Topic `inventory.availability_enriched` do Flink tạo được bật **Real-Time Context Engine** thành Lightning Table. Agent watsonx Orchestrate truy cập qua MCP, đọc đúng dòng dữ liệu vừa tính, không qua ETL hay kho trung gian."

Hỏi agent:

| Câu hỏi | Kỳ vọng |
|---|---|
| "Mã RS-0034 ở HCM-01 còn bao nhiêu?" | Số tồn kho (lần test: 134) |
| "Kitchen Essential 082 ở Hanoi còn hàng không?" | Tìm theo tên + thành phố |

**Điểm nhấn:** bán sản phẩm đó ở `/admin`, hỏi lại. Con số giảm trong vài giây.

> "Từ giao dịch ở database đến câu trả lời của agent đi qua Debezium, Kafka, Flink, RTCE, tất cả trên Confluent Cloud."

Nếu agent lỗi, kiểm tra dữ liệu RTCE bằng truy vấn trực tiếp:

```powershell
confluent lightning query --environment env-5n7pw2 --cluster lkc-22djm2y `
  --sql "SELECT sku, store_code, quantity, status FROM ``inventory.availability_enriched`` WHERE sku = 'RS-0034' AND store_code = 'HCM-01' LIMIT 1"
```

---

## 7. Chốt (0:30)

> "Bốn giá trị của Confluent Cloud trong demo này:
> 1. **Không cần code tích hợp.** Debezium và JDBC sink là connector managed.
> 2. **Một change log, nhiều consumer.** Replica, Flink và AI agent cùng đọc, thêm consumer mới không đụng ứng dụng.
> 3. **Xử lý streaming bằng SQL.** Flink serverless, không tự quản cluster.
> 4. **Quản trị và quan sát.** Schema Registry giữ hợp đồng dữ liệu, Stream Lineage chứng minh luồng thực tế."

---

## Hỏi đáp thường gặp

**Kafka hoặc Confluent lỗi thì sao?** Ứng dụng vẫn ghi vào database. Debezium tiếp tục từ LSN đã xác nhận khi phục hồi, không mất dữ liệu. Replica và output Flink tạm cũ.

**Trùng sự kiện?** At-least-once. Sink upsert theo khóa chính; consumer bổ sung hàng dùng idempotency key `replen:{store}:{product}:{source_version}`.

**Vì sao cần topic `availability_enriched`?** Lightning Table truy vấn một bảng, không join. Flink job 05 join sẵn `sku`, tên sản phẩm, mã và tên cửa hàng.

**Chi phí?** Cluster Basic, Flink pool và connector tính phí khi chạy. Dùng `scripts\teardown_cloud.ps1 -DryRun` để xem những gì sẽ xóa.

**Production-ready chưa?** Pattern thì có (WAL CDC, Avro, Flink changelog, upsert sink). Còn thiếu: quản lý secret, ACL topic, CI/CD cho Flink SQL, và xử lý cảnh báo state không TTL của Flink.

## Nếu có sự cố

| Triệu chứng | Xử lý |
|---|---|
| Stream Lineage trống | `.\scripts\demo_warmup.ps1`, chờ 1-2 phút, mở rộng khoảng thời gian |
| `replenishment.requests` không có consumer | Chạy lại Terminal 1 |
| Bán hàng báo `INSUFFICIENT_STOCK` | Warm-up tự nhập hàng, hoặc `bash scripts/demo.sh seed` |
| Cột replica "not readable" | Thiếu `SERVING_DB_URL` trong `.env` |
| Agent RTCE không trả lời | `confluent rtce rtce-topic list --environment env-5n7pw2 --cluster lkc-22djm2y` (cần `ACTIVE`), hoặc dùng agent Neon |

## Bản 5 phút

Giữ phần **0 → 1 → 2 (chỉ Topics) → 4 → 5 → 6 → 7**, mỗi phần cắt còn 40-60 giây; bỏ phần 3 và vòng bổ sung hàng.

## Sau demo

Ctrl+C để dừng vòng warm-up và consumer. Connector, Flink và cluster tính phí khi đang chạy, xem "Teardown and cost" trong [`confluent-cloud-setup.md`](confluent-cloud-setup.md).
