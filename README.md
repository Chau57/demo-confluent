# RetailSync — Demo đồng bộ dữ liệu bán lẻ

RetailSync minh họa luồng giao dịch bán lẻ từ FastAPI và PostgreSQL đến Confluent Cloud. Thay đổi đã commit được Debezium đưa vào Kafka, JDBC sink đồng bộ sang database đích, còn Flink SQL tính tồn kho khả dụng, cảnh báo tồn thấp và yêu cầu bổ sung hàng.

## Phạm vi repository

Repo chứa mã ứng dụng, giao diện, database migrations, script hỗ trợ và tài liệu thiết kế. Thư mục `confluent/` được quản lý riêng, không được Git theo dõi và không nằm trong bản clone từ GitHub. Bộ này bao gồm connector configs, Flink SQL, Avro schemas, script triển khai và cloud snapshots.

Để chạy toàn bộ pipeline, cần một môi trường Confluent đã triển khai hoặc bộ cấu hình `confluent/` riêng phù hợp với phiên bản ứng dụng. Các runbook cũ có lệnh trỏ tới thư mục này chỉ áp dụng khi đã có bộ cấu hình đó. Xem [hướng dẫn đọc tài liệu](docs/README.md).

## Kiến trúc

```mermaid
flowchart LR
    UI[Customer / Admin UI] --> API[FastAPI]
    API -->|Transaction| SRC[(PostgreSQL nguồn)]
    SRC -->|WAL| DBZ[Debezium]
    DBZ --> K[Kafka CDC topics]
    K --> JDBC[JDBC sink]
    JDBC --> TGT[(PostgreSQL đích)]
    K --> FLINK[Flink SQL]
    FLINK --> DERIVED[Availability / Low stock / Replenishment]
    DERIVED --> SINK[Serving sinks]
    SINK --> TGT
    TGT -->|Đọc dữ liệu đồng bộ| API
```

Giao dịch ghi hoàn tất tại database nguồn. Replica và dữ liệu Flink cập nhật bất đồng bộ, vì vậy dashboard có thể hiển thị độ trễ giữa các bản sao.

## Chức năng chính

- Quản lý sản phẩm, khách hàng, cửa hàng và tồn kho.
- Tạo và hoàn tất đơn bán hàng, trả hàng, nhập hàng và chuyển kho.
- So sánh tồn kho nguồn, replica và kết quả Flink trên dashboard.
- Xử lý yêu cầu bổ sung hàng từ Kafka bằng consumer riêng.
- Thu thập metrics và chạy benchmark bằng các script trong repo.

## Chạy ứng dụng với database đã chuẩn bị

Yêu cầu Python 3.11 và PostgreSQL có schema RetailSync. Hướng dẫn chuẩn bị database nằm trong [Neon setup](docs/neon-setup.md); cấu trúc dữ liệu nằm trong [data model](docs/data-model.md).

Chạy các lệnh sau từ thư mục gốc bằng PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r backend\requirements.txt
Copy-Item .env.example .env
```

Điền kết nối vào `.env` trước khi khởi động:

| Biến | Mục đích |
|---|---|
| `SOURCE_DB_URL` | Database nguồn; URL dạng `postgresql+asyncpg://...` |
| `SERVING_DB_URL` | Database đích chứa replica và serving tables |
| `DATABASE_URL_UNPOOLED` | Nếu được đặt, ứng dụng dùng giá trị này thay cho `SERVING_DB_URL` |

```powershell
.\.venv\Scripts\python.exe -m uvicorn app.main:app --app-dir backend --host 127.0.0.1 --port 8000
```

| Giao diện | Địa chỉ |
|---|---|
| Cửa hàng | http://127.0.0.1:8000/customer |
| Dashboard pipeline | http://127.0.0.1:8000/admin |
| API docs | http://127.0.0.1:8000/docs |

Giao diện dùng HTML, CSS và JavaScript trong `backend/static/`, không cần build Node. Dashboard cần database đích và pipeline đang chạy để hiển thị đầy đủ ba bản sao. Khởi động API không tự triển khai Kafka, connector hay Flink.

## Kiểm tra pipeline đã triển khai

Cài thư viện Kafka khi cần chạy consumer hoặc các công cụ Kafka:

```powershell
.\.venv\Scripts\python.exe -m pip install -r scripts\requirements-kafka.txt
.\.venv\Scripts\python.exe scripts\pipeline_demo_run.py
```

Chỉ chạy kiểm tra trên môi trường demo: kịch bản có thể tạo giao dịch để đo hội tụ. Các biến Kafka và Schema Registry được mô tả trong `.env.example` và [Confluent Cloud setup](docs/confluent-cloud-setup.md).

Để xử lý bổ sung hàng tự động, chạy trong terminal riêng:

```powershell
.\.venv\Scripts\python.exe scripts\replenishment_consumer.py --auto-advance
```

Tùy chọn `--auto-advance` tự chuyển yêu cầu qua bước gửi và nhận hàng. Bỏ tùy chọn này nếu muốn thao tác chuyển kho qua API.

## Tài liệu

| Nội dung | Tài liệu |
|---|---|
| Phạm vi, điều kiện và thứ tự đọc | [docs/README.md](docs/README.md) |
| Kiến trúc | [Architecture](docs/architecture.md) |
| Database và API | [Data model](docs/data-model.md), [API contracts](docs/api-contracts.md) |
| Hợp đồng CDC | [CDC contracts](docs/cdc-contracts.md) |
| Luồng dữ liệu tham chiếu | [Data lineage](docs/data-lineage.md) |
| Demo và thuyết trình | [Demo runbook](docs/demo-runbook.md), [Presentation script](docs/presentation-script.md) |
| Metrics và benchmark | [Observability](docs/observability.md) |
| Đặc tả và kết quả tham chiếu | [Specs](specs/README.md) |

## Kiểm thử và giới hạn của bản clone

Các test trong `tests/` bao gồm kiểm tra ứng dụng, tích hợp database và pipeline. Test đọc connector configs, Flink SQL hoặc kiểm tra lineage cần bộ `confluent/` riêng; vì vậy bản clone GitHub không đủ để chạy toàn bộ suite. Test live còn cần database và dịch vụ tương ứng đã cấu hình.

Tương tự, các lệnh trong `infrastructure/scripts/`, Compose cho Confluent và `scripts/generate_lineage.py` có thể phụ thuộc bộ cấu hình riêng. `docs/data-lineage.md` là bản tham chiếu đã sinh trước đó, không phải bằng chứng pipeline hiện đang hoạt động. Kết quả đo đã ghi trong specs thuộc môi trường và thời điểm nêu trong tài liệu.

## Cấu trúc repo

```text
backend/            FastAPI, nghiệp vụ và giao diện
db/                Migrations và dữ liệu seed
scripts/           Công cụ database, demo, consumer, benchmark và lifecycle
infrastructure/    Script hỗ trợ môi trường local
observability/     Cấu hình Prometheus và Grafana
benchmark_results/ Báo cáo benchmark
docs/              Hướng dẫn và tài liệu thiết kế
specs/             Đặc tả triển khai và kiểm chứng
tests/             Kiểm thử
```

Không commit `.env`, credentials hay bộ cấu hình triển khai riêng. Việc bỏ `confluent/` khỏi phiên bản hiện tại không xóa các bản của thư mục này trong lịch sử Git.
