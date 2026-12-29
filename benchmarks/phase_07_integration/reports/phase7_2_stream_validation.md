# Kiểm chứng luồng streaming Phase 7.2

## Cách chạy lại

Từ thư mục gốc, dùng JDK 17 trở lên và Maven để đóng gói jar. Khởi tạo stack theo hướng dẫn [hạ tầng](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/infra/phase7/README.md) rồi thêm profile stream và gọi script submit.

```powershell
mvn -f phase7/flink/pom.xml package
docker compose -f infra/phase7/compose.yaml --profile stream up -d --wait
powershell.exe -NoProfile -ExecutionPolicy Bypass -File infra/phase7/submit-stream.ps1
```

Để ingest shard crawler bất biến, mount file vào container relay hoặc sao chép vào thư mục fixture riêng, rồi gọi `python -m phase7.relay --import-parquet /path/to/shard.parquet --once`. Relay chạy liên tục quét Bronze manifest. Mỗi manifest chỉ có receipt khi toàn bộ message đã được broker confirm. Khâu nhập hỗ trợ file Parquet cũ và xuất ORC Snappy theo manifest lên HDFS.

## Kết quả xác minh trên Docker cục bộ

| Kiểm tra | Quan sát |
|---|---|
| Java Flink và Python | Maven package thành công với Flink 1.20.3. Bốn bài unittest của stream đạt, gồm round trip ORC, replay ID, malformed envelope, stale body và tạo sự kiện theo A2 |
| RabbitMQ vhost | Lần đầu Java nhận vhost rỗng với URI kết thúc bằng `/`. Đã chuẩn hóa về vhost mặc định và submit lại |
| Dòng thật với fixture | Job `0743707236a6f0a46ef780e043bb7a33` nhận bài từ Bronze ORC qua RabbitMQ. Sink trả HTTP 204, Silver có đúng article key, nhãn accident và trạng thái dedup unchecked. MongoDB revision 2 có một link và sự kiện ghi nhận 2 người tử vong |
| Replay cùng message | Phát lại đúng bytes, sau đó xác minh một revision theo operation ID và một link theo article key |
| Checkpoint | Flink báo 8/8 checkpoint hoàn tất tại mốc kiểm tra đầu tiên, external path tại `hdfs://namenode:8020/a2/flink/checkpoints/0743707236a6f0a46ef780e043bb7a33/chk-8` |
| Poison payload | Payload thử nghiệm không phải JSON đi qua Flink vào HDFS quarantine với bytes nguyên vẹn. MongoDB có receipt, DLQ có một message chờ. Từ publish đến receipt khoảng 6,469 giây trong lần thử |

Số 69,197 giây của phép thử dòng thật bao gồm thời gian sửa vhost, submit lại và chờ xác minh replay. Đây là thời gian thực hiện phép thử, chưa phải số đo độ trễ steady-state.

## Phạm vi đã xác minh và phần còn lại

Bộ nhận giao lại được khi chưa ACK. Flink ACK tag sau checkpoint hoàn tất, endpoint trả thành công sau HDFS publish và MongoDB commit. Checkpoint không tuần tự hóa delivery tag của RabbitMQ vì tag chỉ có hiệu lực trên channel hiện tại. Khi khôi phục, delivery chưa ack được RabbitMQ gửi lại và sink đối chiếu operation ID.

Hiện Flink chia khóa theo article key với một slot mặc định. Thời gian xuất bản và giới hạn matching 4 giờ lấy từ logic A2. Đã bổ sung watermark trễ 5 phút và TTL 4 ngày theo khóa. Xem [thử gián đoạn, phục hồi có state và các lần thử lại](phase7_5_recovery.md). Cần kiểm chứng trên tải cao hơn trước khi tăng số slot.

Kernel dùng snapshot MongoDB và DuckDB tạm để chạy nguyên thuật toán hiện tại. Khối lượng dữ liệu và chi phí tạo snapshot phải đo trên tải mục tiêu trước khi nâng song song. ORC hiện chứa payload JSON cấp dòng với manifest kiểm tra toàn vẹn. Chiếu cột vật lý theo schema và compact cụm file nhỏ còn cần đánh giá.
