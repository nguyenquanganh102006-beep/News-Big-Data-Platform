# News-Big-Data-Platform

## A2 Incremental Medallion

Phase 7 dùng HDFS với 3 DataNode, RF2, ORC Snappy, Python + Polars, Apache Flink, RabbitMQ và MongoDB. Analytics và Serving đọc trực tiếp MongoDB Gold theo snapshot. [Khởi động Phase 7](infra/phase7/README.md) · [Thay đổi vận hành](docs/phase7/runtime_simplification.md). Đã chạy tích hợp Phase 7 trên Docker. [Tiến độ tối ưu 7.7](docs/phase7/phase7_7_progress.md). [Kiến trúc và kế hoạch](docs/phase7/phase7_progress.md)

### Pipeline Phase 7

RSS 5 phút → Bronze HDFS → RabbitMQ → Flink → lọc và trích xuất → Silver Streaming → matching 4 giờ → MongoDB Gold.

Python + Polars chạy mỗi 24 giờ khi có thay đổi. Batch chuẩn hóa và lọc trước khi so trùng bài tai nạn trong 24 giờ, sau đó trích xuất, ghi Silver Batch và đối soát sự kiện trong 72 giờ. Dashboard Phase 7 dùng Analytics API tại cổng 18084 và mở ở cổng 18501.

### Pipeline A2 cũ trên máy cục bộ

[Kiến trúc, vận hành, khôi phục và kết quả kiểm thử](docs/a2_baseline_final.md)

RSS → Bronze Parquet → Kafka → journal DuckDB → Silver theo ngày → Gold → Streamlit.

Streaming chỉ xử lý bài thay đổi và tìm ứng viên trong 4 giờ trước lúc đăng. Batch đối soát 72 giờ gần nhất mỗi 24 giờ nếu có thay đổi. Bài đến muộn được tách theo ngày UTC. Dashboard đọc một bản hợp nhất đã đóng. Crawler RSS chạy mỗi 5 phút, producer kiểm tra Bronze mỗi 5 giây.

### Chạy từ thư mục gốc trên PowerShell

```powershell
python -m venv .venv
.venv/Scripts/python.exe -m pip install -e .
$env:PYTHONPATH = 'src'
$env:PYTHONUTF8 = '1'
docker compose up -d --wait kafka
.venv/Scripts/python.exe -m main
```

Với thế hệ cũ không tương thích, xem [hướng dẫn chuyển phiên bản](docs/a2_baseline_final.md#van-hanh) trước khi chạy. Mở terminal thứ hai cho dashboard tại http://localhost:8501.

```powershell
$env:PYTHONPATH = 'src'
.venv/Scripts/python.exe -m streamlit run src/dashboard/app.py
```

- Dừng dịch vụ bằng `.venv/Scripts/python.exe -m main --stop`.
- Nhập các shard lịch sử và đối soát một lượt bằng `.venv/Scripts/python.exe -m main --history --once`.
- Crawler lịch sử độc lập chỉ ghi Bronze. Xem tiến độ thật ở `data_artifacts/history_500k/progress.json`. Tên thư mục cũ được giữ để bảo toàn checkpoint.
- Các lệnh `--step`, [luồng cũ](docs/flow.md), [cài đặt cũ](docs/setup.md) và [Redis Queue](docs/details/streaming.md) phục vụ các giai đoạn trước. A2 chỉ dùng Kafka làm broker.
