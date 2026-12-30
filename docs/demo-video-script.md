# Script quay video demo Confluent Cloud

> Giọng nói tự nhiên, dùng để đọc khi quay. Nội dung kỹ thuật khớp với [`demo-script-10min.md`](demo-script-10min.md).
> Quy ước: **[Thao tác]** là việc làm trên màn hình, `(...)` là gợi ý cách nói, `/` là chỗ ngắt nhẹ.
> Video cắt ghép được nên không cần đọc đúng giờ. Nếu lỡ vấp thì dừng một nhịp rồi nói lại câu đó.

## Chuẩn bị trước khi bấm quay

- `http://127.0.0.1:8000/health` trả `status: ok`.
- Chạy warm-up để Stream Lineage có dữ liệu: `.\scripts\demo_warmup.ps1 -Loop -IntervalSeconds 20`.
- Chạy consumer bổ sung hàng nếu muốn quay vòng khép kín: `.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance`.
- Mở sẵn 7 tab theo thứ tự: `/admin`, Connectors, Topics (`retailsync.cdc.inventory_balances` → Messages), Schema Registry, Flink Statements, Stream Lineage, watsonx Orchestrate.
- Chọn sẵn SKU `RS-0034` tại `HCM-01` và kiểm tra tồn kho còn hàng.
- Tắt thông báo, ẩn thông tin nhạy cảm (API key, chuỗi kết nối) khỏi màn hình.

---

## 0. Mở đầu — [Màn hình: sơ đồ trong README]

"Xin chào mọi người. / Hôm nay mình muốn cho mọi người xem một thứ khá hay ho với Confluent Cloud.

Hầu hết hệ thống bán lẻ đều có một database giao dịch. / Và các bộ phận khác muốn lấy dữ liệu thì phải tự kéo, thường là bằng batch hoặc ETL. / Chậm, và rất dễ lệch.

Trong video này mình sẽ biến chính cái database đó thành một dòng sự kiện thời gian thực. / Bắt thay đổi bằng connector có sẵn, lưu trên Kafka, xử lý bằng Flink SQL, quản trị bằng Schema Registry, và cuối cùng là cấp dữ liệu cho cả AI agent.

Điều mình thích nhất là: / trong toàn bộ luồng này, mình không viết một dòng code Kafka nào."

## 1. Tạo sự kiện nguồn — [Tab 1: `/admin`]

"Mình bắt đầu từ đây. Đây là trang quản trị của ứng dụng bán lẻ.

**[Thao tác]** Chọn cửa hàng `HCM-01`, bấm **Sell**, đặt một đơn.

Okay, mình vừa bán một sản phẩm. / Thực chất là ghi một giao dịch vào Postgres thôi.

Có một điểm quan trọng: ứng dụng này hoàn toàn không biết Kafka là gì. / Nó chỉ ghi vào database như bình thường. / Từ đây trở đi, mọi thứ là việc của Confluent.

Mình để tab này đó, lát nữa quay lại xem kết quả."

## 2. Debezium CDC và Kafka topic — [Tab 2: Connectors → Tab 3: Topics]

"Giờ mình sang Confluent Cloud. / Đây là trang Connectors.

Mọi người thấy có 15 connector, và tất cả đều đang RUNNING. / Gồm 2 Debezium để lấy dữ liệu ra, 11 JDBC sink để ghi replica, và 2 sink phục vụ.

Điều đáng nói là đây đều là connector managed. / Mình không phải dựng Kafka Connect, không phải vá lỗi, cũng không phải quản lý worker nào cả.

**[Thao tác]** Mở `retailsync-debezium-transactions`.

Mình mở thử connector này. / Tasks đang RUNNING, đây là danh sách bảng nó theo dõi, và định dạng đầu ra là Avro.

Debezium đọc thẳng WAL của Postgres qua logical replication. / Nên nó bắt được từng thay đổi mà không cần hỏi ứng dụng.

Mình tách làm hai connector. / Một cái cho dữ liệu ít đổi như sản phẩm, cửa hàng. Một cái cho dữ liệu đổi liên tục như đơn hàng, chuyển kho, tồn kho. / Làm vậy để chỉnh từng cái mà không ảnh hưởng cái kia.

**[Thao tác]** Qua Tab 3, mở `retailsync.cdc.inventory_balances` → **Messages**.

Giờ xem dữ liệu thực tế. / Đây là topic tồn kho. / Mọi người nhìn bản ghi mới nhất, đây chính là giao dịch mình vừa bán lúc nãy.

Có phần `before`, là trạng thái trước. Có phần `after`, là trạng thái sau. / Cùng với loại thao tác và vị trí LSN trong log của database.

Cả cluster có 17 topic, trong đó 11 topic `retailsync.cdc.*` là do connector tự tạo."

## 3. Schema Registry — [Tab 4]

"Tiếp theo là chuyện dữ liệu có đáng tin hay không. / Mình sang Schema Registry.

**[Thao tác]** Mở subject `retailsync.cdc.inventory_balances-value`.

Đây là schema Avro của topic tồn kho. / Và mọi người để ý chế độ tương thích là BACKWARD.

Tổng cộng có 45 subject. / Nghĩa là mọi topic đều có hợp đồng dữ liệu rõ ràng.

Ví dụ bảng nguồn thêm một cột. / Schema sẽ tiến hóa có kiểm soát, và các consumer cũ không bị vỡ. / Đây là phần Stream Governance của Confluent."

## 4. Flink SQL — [Tab 5: Flink Statements]

"Giờ đến phần mình thích nhất, là xử lý dữ liệu. / Mình mở Flink.

Có bốn statement đang chạy trên một compute pool tối đa 5 CFU. / Nó serverless hoàn toàn, và mình viết bằng SQL.

**[Thao tác]** Mở lần lượt từng statement, chỉ vào SQL và trạng thái RUNNING.

Statement đầu tiên tính tồn kho khả dụng từ dòng changelog. / Statement thứ hai phát hiện hàng xuống dưới ngưỡng. / Statement thứ ba phát yêu cầu bổ sung hàng. / Còn statement cuối join thêm tên sản phẩm và tên cửa hàng, để dữ liệu dễ đọc hơn.

Mọi người để ý: ba statement đầu cùng đọc chung một topic CDC. / Nên muốn thêm logic mới, mình chỉ cần thêm một statement. / Không phải đụng vào ứng dụng.

**[Thao tác]** Quay lại Tab 1, chỉ cột Flink đã đồng bộ và độ trễ trong **Operation history**.

Giờ quay lại trang quản trị lúc nãy. / Cột Flink đã khớp với database nguồn rồi. / Và đây là độ trễ, từ lúc commit đến lúc Flink tính xong chỉ vài giây. / Con số này đo thật từ trình duyệt, không phải mình tự nghĩ ra."

*(Tùy chọn)* **[Thao tác]** Bấm **1 · Sell down to threshold**.

"Thử thêm một chuyện nữa. / Mình bán cho tới khi tồn kho chạm ngưỡng. / Flink tự phát yêu cầu bổ sung hàng, consumer nhận được và tạo phiếu chuyển kho. / Tồn kho tăng lại, CDC báo ngược về Flink, và yêu cầu tự rút. / Vòng lặp khép kín, không cron, không polling."

## 5. Stream Lineage — [Tab 6]

"Bây giờ mình muốn chứng minh những gì mình nói là thật. / Đó là việc của Stream Lineage.

Có một điều cần biết: Lineage chỉ vẽ đường nối khi có bản ghi thực sự chạy qua trong khoảng thời gian đã chọn. / Nên đây là quan sát thực tế, không phải sơ đồ ai đó vẽ tay.

**[Thao tác]** Click `retailsync.cdc.inventory_balances`, đi theo mũi tên.

Mình bắt đầu từ topic tồn kho. / Đi theo mũi tên qua Flink, rồi ra `inventory.availability` và `inventory.low_stock_alerts`.

**[Thao tác]** Click một cạnh.

Click vào một cạnh là xem được throughput.

**[Thao tác]** Click `replenishment.requests`.

Còn đây là topic yêu cầu bổ sung hàng. / Mọi người thấy consumer group `retailsync-replenishment-consumer` đang đọc nó."

*(Nếu node connector hiện `lcc-xxxxx`)* "Mọi người thấy connector hiện dạng `lcc` gì đó. / Đó là ID do Confluent gán cho connector managed. / Tên `retailsync-*` thì xem ở trang Connectors."

## 6. Real-Time Context Engine và AI agent — [Tab 7: Orchestrate]

"Phần cuối cùng, và mình nghĩ là phần hấp dẫn nhất. / Làm sao đưa dữ liệu streaming này cho AI dùng.

Topic `inventory.availability_enriched` do Flink tạo ra được bật Real-Time Context Engine, biến thành một Lightning Table. / Agent trong watsonx Orchestrate truy cập qua MCP, và đọc đúng dòng dữ liệu vừa tính. / Không qua ETL, không qua kho trung gian nào.

**[Thao tác]** Hỏi: "Mã RS-0034 ở HCM-01 còn bao nhiêu?"

Mình hỏi thử. / Agent trả về 134 cái. / Khớp với số trên hệ thống.

**[Thao tác]** Hỏi: "Kitchen Essential 082 ở Hanoi còn hàng không?"

Hỏi kiểu khác nữa, lần này theo tên sản phẩm và thành phố. / Vẫn trả lời được.

**[Thao tác]** Qua `/admin`, bán sản phẩm RS-0034 ở HCM-01, rồi quay lại hỏi agent lần nữa.

Giờ mình bán thêm một cái, rồi hỏi lại. / Mọi người thấy con số giảm. / Chỉ mất vài giây.

Để mình nói rõ: từ giao dịch trong database đến câu trả lời của agent, dữ liệu đi qua Debezium, Kafka, Flink, rồi RTCE. / Tất cả trên Confluent Cloud."

## 7. Chốt

"Vậy là mình đã đi hết một vòng. / Mình tóm lại bốn điều.

Một: không cần code tích hợp. Debezium và JDBC sink đều là connector managed.

Hai: một change log nhưng nhiều consumer dùng chung. Replica, Flink và AI agent cùng đọc. Thêm consumer mới cũng không phải đụng vào ứng dụng.

Ba: xử lý streaming bằng SQL. Flink serverless, không phải tự quản cluster.

Bốn: có quản trị và quan sát. Schema Registry giữ hợp đồng dữ liệu, Stream Lineage chứng minh luồng chạy thật.

Cảm ơn mọi người đã xem. / Hẹn gặp lại."

---

## Mẹo khi quay

- Trước mỗi lần chuyển tab, nói câu dẫn ("Giờ mình sang...") rồi mới chuyển, để người xem không bị lạc.
- Di chuột chậm tới chỗ đang nói. Nói xong ý rồi mới click.
- Đợi trang tải xong rồi mới nói, phần chờ có thể cắt khi dựng.
- Nếu Stream Lineage trống: chạy `.\scripts\demo_warmup.ps1`, chờ 1-2 phút, mở rộng khoảng thời gian.
- Nếu agent không trả lời: kiểm tra kết nối RTCE và truy vấn Lightning Table trực tiếp theo `docs/demo-script-10min.md`.
- Quay xong nhớ Ctrl+C dừng vòng warm-up và consumer. Connector, Flink và cluster tính phí khi đang chạy, xem `scripts\teardown_cloud.ps1 -DryRun`.
