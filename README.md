# News Big Data Platform

Nền tảng tổng hợp tin tai nạn giao thông đường bộ từ báo tiếng Việt và tiếng Anh. Một vụ có thể xuất hiện trên nhiều báo với thời điểm đăng và số thương vong khác nhau. Hệ thống giữ lại nguồn tin, nhận diện nội dung trùng, ghép bài theo vụ và chuyển trường hợp thiếu bằng chứng sang hàng chờ duyệt.

## Kiến trúc hiện tại

```mermaid
flowchart LR
    RSS[Nguồn RSS] --> C[Collector]
    C --> B[(Bronze · HDFS)]
    B --> R[Relay] --> Q[RabbitMQ] --> F[Apache Flink]
    F -->|HTTP| W[Streaming · Python]
    B --> P[Batch · Python + Polars]
    W --> SS[(Silver theo giờ · HDFS)]
    P --> SB[(Silver theo ngày · HDFS)]
    W --> G[(Gold · MongoDB)]
    P --> G
    G --> A[Analytics API] --> D[Streamlit]
    G --> S[Serving API]
    B -->|Thống kê crawl| A
```

| Thành phần | Công nghệ và nhiệm vụ |
| --- | --- |
| Thu thập và lưu trữ | Python đọc RSS. HDFS lưu ORC nén Snappy với 1 NameNode, 3 DataNode và hệ số nhân bản 2. |
| Xử lý trực tuyến | RabbitMQ chuyển bài. Flink quản lý trạng thái và checkpoint. Worker Python lọc, trích xuất và ghép vụ. |
| Đối soát | Python và Polars xử lý theo lô, dùng chung quy tắc nghiệp vụ với luồng trực tuyến. |
| Khai thác | MongoDB lưu sự kiện, liên kết và phiên bản. Hai API cung cấp thống kê và tra cứu chi tiết cho ứng dụng. |

Các bảng cục bộ trong `data/bronze`, `data/silver` và các bản xuất trong `data/gold` dùng **ORC Snappy**. Dùng `news_platform.common.local_orc.read_frame` để đọc lại đúng kiểu dữ liệu của Polars. HDFS vẫn dùng schema ORC của Medallion. Xem [hướng dẫn chuyển dữ liệu cũ và giữ checkpoint](docs/phase7/historical_backfill.md#chuyển-các-bảng-cục-bộ-sang-orc).

**Trạng thái xử lý.** Streaming và batch ghép vụ trên bản chụp MongoDB trong RAM. Khi ghi Gold, worker kiểm tra phiên bản để tránh ghi đè cập nhật đồng thời. MongoDB lưu trạng thái bền vững của Gold. SQLite vẫn dùng cho sổ theo dõi crawl và hàng đợi nạp lịch sử. Khi đổi phiên bản worker, xem [hướng dẫn tạo lượt lịch sử riêng](docs/phase7/historical_backfill.md) trước khi chạy lại.

**Streaming.** Collector đọc RSS mỗi 5 phút. Relay quét manifest Bronze mỗi 5 giây. Khi có tin, worker xử lý ngay, ghi Silver theo giờ UTC và tìm vụ phù hợp trong 4 giờ trước đó.

**Batch.** Mỗi ngày theo UTC, bộ lập lịch kiểm tra dữ liệu thay đổi và các ngày cần xử lý bù. Batch đối soát trong cửa sổ 72 giờ, ghi Silver theo ngày và cập nhật Gold. Chu kỳ 24 giờ độc lập với phạm vi ghép vụ.

## Bắt đầu nhanh

Trong PowerShell tại thư mục gốc, dùng Python 3.11 và Docker Compose v2 để chuẩn bị môi trường phát triển. Các lệnh dưới đây chỉ cài đặt và kiểm tra cấu hình.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
docker compose --env-file .env config --quiet
```

Làm tiếp theo [hướng dẫn khởi động](docs/setup.md) để dựng dịch vụ, gửi job Flink và bật thu thập. Dùng máy có các cổng trống và volume riêng khi thử nghiệm.

## Dashboard

Mở [Streamlit trong Compose](http://127.0.0.1:18501) sau khi bật các profile `analytics` và `dashboard`. Theo dõi số vụ, thương vong, phân bố địa lý và truy ngược bài báo. [Hướng dẫn vận hành](docs/operations.md) giải thích giao diện cục bộ ở cổng 8501 và cách nhận biết chế độ Merged có dữ liệu giả lập. Khi báo cáo số liệu thực, chọn nguồn Gold thật và kiểm tra phạm vi thời gian.

## Cấu trúc kho mã

| Đường dẫn | Nội dung |
| --- | --- |
| [src/news_platform](src/news_platform/) | Mã ứng dụng Python theo chức năng |
| [infrastructure](infrastructure/) và [docker-compose.yml](docker-compose.yml) | Job Flink, cấu hình dịch vụ và môi trường chạy |
| [configs](configs/) và [scripts](scripts/) | Mẫu cấu hình, tác vụ vận hành, nạp lịch sử và mô phỏng |
| [tests](tests/) | Kiểm thử ứng dụng và tích hợp |
| [benchmarks](benchmarks/) | Thực nghiệm, phương pháp đo và kết quả theo giai đoạn |

## Benchmark và phạm vi áp dụng

[Mục lục benchmark từ Phase 0 đến Phase 7](benchmarks/README.md) trình bày dữ liệu đầu vào, các phương án từng thử nghiệm và mức độ hoàn thành. Kết quả gắn với cấu hình, dữ liệu và phiên bản tại thời điểm đo. Ba DataNode trên cùng máy chỉ mô phỏng sự cố từng dịch vụ. RSS có thể thiếu nội dung, nên số vụ ghi nhận phản ánh phạm vi tin đã thu thập.

## Đọc thêm

[Kiến trúc](docs/architecture.md) · [Cài đặt](docs/setup.md) · [Luồng xử lý](docs/data_pipeline.md) · [Lược đồ dữ liệu](docs/data_schema.md) · [Vận hành](docs/operations.md) · [Báo cáo tái cấu trúc](docs/refactor_report.md)
