# Hướng dẫn đọc tài liệu RetailSync

## Phạm vi bản công khai

Repository cung cấp mã ứng dụng và tài liệu tham chiếu. Thư mục `confluent/` được lưu riêng và bị bỏ qua bởi Git; bản clone từ GitHub không có connector configs, Flink SQL, Avro schemas, cloud snapshots hoặc các script bên trong thư mục đó.

Các đường dẫn `confluent/...` xuất hiện trong tài liệu triển khai là đường dẫn trên máy của người vận hành sau khi đã bổ sung bộ cấu hình riêng tương thích. Không thể chạy toàn bộ runbook triển khai chỉ bằng bản clone này. Việc ngừng theo dõi thư mục không dừng các tài nguyên cloud đã chạy và không xóa lịch sử Git.

## Thứ tự đọc

1. [README chính](../README.md): tổng quan và cách khởi động API với database đã chuẩn bị.
2. [Kiến trúc](architecture.md), [mô hình dữ liệu](data-model.md) và [API contracts](api-contracts.md): chức năng và ranh giới hệ thống.
3. [CDC contracts](cdc-contracts.md) và [data lineage](data-lineage.md): hợp đồng sự kiện và luồng dữ liệu tham chiếu.
4. [Neon setup](neon-setup.md), [Confluent Cloud setup](confluent-cloud-setup.md) và [SPEC-006](../specs/006-neon-confluent-cloud-runbook.md): tham khảo triển khai khi đã có bộ cấu hình riêng.
5. [Demo runbook](demo-runbook.md) và [kịch bản thuyết trình](presentation-script.md): trình diễn trên môi trường đã chuẩn bị.
6. [Observability](observability.md) và [specs](../specs/README.md): theo dõi, kiểm thử và kết quả lịch sử.

## Điều kiện sử dụng

| Tác vụ | Cần chuẩn bị |
|---|---|
| Chạy API và giao diện | Python, database nguồn và schema RetailSync |
| So sánh nguồn / replica / Flink | Database đích, connector và Flink đang hoạt động |
| Triển khai pipeline từ đầu | Bộ `confluent/` riêng, tài khoản và cấu hình dịch vụ |
| Chạy stack Confluent local | Docker và các file cấu hình/JAR được runbook yêu cầu |
| Sinh hoặc kiểm tra lineage | Connector configs và Flink SQL trong bộ riêng |
| Chạy test tích hợp/live | Các dịch vụ, biến môi trường và dữ liệu demo tương ứng |

Các ID tài nguyên, số lượng connector và kết quả PASS trong tài liệu là thông tin của lần triển khai tham chiếu, không khẳng định trạng thái cloud hiện tại. Kiểm tra trạng thái thực tế trước khi demo. Các kịch bản seed, warm-up và end-to-end có thể thay đổi dữ liệu; dùng database demo dành riêng.
