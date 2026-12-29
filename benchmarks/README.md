# Hồ sơ thực nghiệm

Các phép đo được lưu theo giai đoạn. Cột cuối ghi quyết định của hệ thống đang vận hành. Một công nghệ có thể đứng đầu bảng điểm ở một giai đoạn nhưng không được triển khai sau tích hợp. Xem [kiến trúc hiện hành](../docs/architecture.md) và [nhật ký tiến độ tại thời điểm đo](shared/reports/benchmark_progress.md).

| Giai đoạn và mục tiêu | Phương án và bằng chứng | Kết quả đã ghi nhận | Hệ thống hiện tại |
|---|---|---|---|
| 0 · Xác định tải, chốt dữ liệu | [Kiểm kê 347 miền](phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md), [phương pháp chọn mẫu](phase_00_data_analysis/reports/phase_0_2_methodology.md) | 13.940 bài lịch sử, 3.211 bài mới và 5.148 bài cho tải đột biến | Bộ mẫu này chỉ phục vụ thực nghiệm |
| 1 · Chọn lưu trữ | [Local và HDFS, JSONL, Parquet, ORC](phase_01_storage/reports/phase_1_storage.md), [thử lỗi](phase_01_storage/reports/phase_1_fault/report.md) | [Hai lượt xác nhận](phase_01_storage/reports/phase_1_final/report.md) đọc đúng 17.151 dòng, kể cả khi dừng một DataNode | Một NameNode, ba DataNode, RF2, ORC Snappy |
| 2 · Đánh giá Batch gia tăng | [Polars, multiprocessing, Spark, Hadoop](phase_02_batch/reports/phase_2/v2/report.md) | B0 đạt 8/8 ở 5 GiB. [Bảy lượt thử lại](phase_02_batch/reports/phase_2/v2/retries.md) bỏ trần bộ nhớ được ghi riêng | Python và Polars, hiện dùng luồng Batch v4 |
| 3 · Đánh giá Streaming | [Python, pool tiến trình, Quix, Spark và Flink](phase_03_streaming/phase3/v2/a2/reports/analysis.md) | 265/265 lượt chính thức hợp lệ. Các engine có ưu thế khác nhau theo nhóm tải | Flink, cửa sổ ghép 4 giờ |
| 4 · So sánh Gold | [DuckDB, PostgreSQL, MongoDB](phase_04_database/phase4/reports/20261228T022318878479Z/report.md) | 321 lượt chính thức gồm khởi động. Báo cáo lưu 474 lượt kể cả thử lỗi. Cassandra chỉ khảo sát | MongoDB |
| 5 · Kiểm tra chuyển tin, giao lại và phục hồi | [Kafka, Redpanda, RabbitMQ Streams, Redis Streams](phase_05_message_broker/phase5/reports/msg8/20261228T053341197434Z/report.md) | [552/552 lượt](phase_05_message_broker/reports/phase5_broker_report.md), trong đó 456 lượt Q1–Q6 gồm khởi động | RabbitMQ. Phân biệt giao thức thử trong Phase 5 với tích hợp thực tế ở Phase 7 |
| 6 · Khả thi và truy vấn phân tích | [28 chức năng](phase_06_analytics/reports/phase6_0_feasibility_report.md), [MongoDB, Parquet + Polars, DuckDB, ClickHouse](phase_06_analytics/reports/phase6_progress.md) | 11 READY, 17 PARTIAL. Đủ 120 lượt chính thức sau khi loại Trino. DuckDB dẫn đầu theo [trọng số V3](phase_06_analytics/phase6/reports/analytics-v3-02/ranking_v3.json) | Truy vấn MongoDB trực tiếp để đọc cùng revision. DuckDB vẫn được dùng nội bộ trong journal và matching |
| 7 · Tích hợp và kiểm tra phục hồi | [Pilot hệ thống](phase_07_integration/reports/phase7_6_system_benchmark.md), [profiling và thử lỗi](phase_07_integration/reports/phase7_7_progress.md) | Pilot và B6 có kết quả. B1, B2, B4 và so sánh B7 chưa đủ bằng chứng hoàn tất trong báo cáo 7.7 | HDFS RF2, RabbitMQ, Flink, Batch v4, MongoDB, Streamlit |

## Cách đọc kết quả

- Các thư mục theo giai đoạn chứa mã, cấu hình, kết quả, đồ thị và báo cáo. Thư mục con mang tên lịch sử như `phase3` giữ nhóm kết quả cùng runner và bản khóa tương ứng. Các báo cáo chuẩn bị có thể ghi “chưa chạy”. Khi xem kết quả cuối, dùng liên kết trong bảng và kiểm tra mốc thời gian.
- So sánh trên cùng tập dữ liệu, giới hạn bộ nhớ và mức replication. Kết quả Docker trên một máy không đại diện cho ba máy vật lý độc lập. Pilot RF3 và lần đo RF2 trong Phase 7 không thể dùng để suy ra mức tăng tốc của riêng một thay đổi.
- Số liệu phân tích, nhãn tham chiếu và workload tổng hợp chỉ dùng trong phạm vi đã mô tả. Các bản ghi giả lập trực tiếp vào Gold sau đó thuộc [kịch bản mô phỏng](../docs/phase7/sim124.md), nằm ngoài các phép đo này.

## Đọc đường dẫn cũ và kiểm tra tĩnh

Mã thí nghiệm, manifest và checksum gốc có đường dẫn gắn với layout khi đo. Giữ nguyên chuỗi đó để đối chiếu chữ ký. [Bảng kiểm tệp](shared/archive.sha256) lưu SHA-256 theo đường dẫn mới, tương đối với thư mục này, chuẩn hóa CRLF thành LF cho tệp văn bản. Các liên kết tương đối trong tài liệu đã được chuyển tới vị trí mới hoặc trỏ tới mã ở revision cũ.

Từ gốc repo chạy lệnh sau bằng Python 3.10 trở lên. Lệnh đọc tệp, kiểm tra SHA-256, phân tích cú pháp Python và kiểm tra liên kết nội bộ, không gọi Docker hoặc khởi động workload.

~~~powershell
python benchmarks/shared/workspace.py --check
~~~

## Môi trường tái lập

Mã cũ dùng đường dẫn tương đối gốc, lệnh `python -m phaseN...`, Docker build context và cả chữ ký mã. Để giải quyết các tham chiếu này mà không đưa alias vào production, dùng bản đóng băng [5c7e4d9](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/tree/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec) ở một thư mục mới ngoài repo. Lệnh chỉ tạo worktree detached, không tự chạy benchmark.

~~~powershell
python benchmarks/shared/workspace.py --prepare ../news-benchmark-checkout
~~~

Đọc README của giai đoạn cần xem từ gốc checkout đó. Nếu một lượt có commit hoặc khóa riêng, dùng đúng mốc ghi trong biên bản của lượt đó. Revision trên là mốc bàn giao, không thay thế các phiên bản đã đo trước đó. Cần lịch sử Git đầy đủ, môi trường Python riêng và các đầu vào ngoại tuyến được nêu trong manifest. Worktree không chứa dữ liệu thô, model cache, volume, checkpoint hay secret cục bộ. Không trỏ các lệnh lịch sử vào broker, cơ sở dữ liệu, HDFS hoặc Docker project đang vận hành.
