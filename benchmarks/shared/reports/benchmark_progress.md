# Tiến độ benchmark kiến trúc A2

Cập nhật **20:07:17 · 28/12/2026** · Giờ Việt Nam

| Giai đoạn | Trạng thái | Kết quả hoặc phạm vi |
|---|---|---|
| 0 · Phân tích và chuẩn hóa | Hoàn thành | [347 miền](../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md) · [13.940 lịch sử, 3.211 mới, 5.148 stress](../../phase_00_data_analysis/reports/phase_0_2_methodology.md) |
| 1 · Lưu trữ | Hoàn thành | [HDFS 1 NameNode, 3 DataNode, RF2, ORC Snappy](../../phase_01_storage/reports/phase_1_final/report.md) · xác nhận 2/2 |
| 2 · Batch | Hoàn thành | [B0 Python + Polars](../../phase_02_batch/reports/phase_2/v2/report.md) đạt 8/8 ở 5 GiB. [7 lượt hết RAM](../../phase_02_batch/reports/phase_2/v2/retries.md) đạt khi chạy lại bỏ trần |
| [3 · Streaming](../../phase_03_streaming/phase3/v2/a2/reports/progress.md) | **Đã xác minh** | **265/265 (100,0%)** · còn 0 lượt |
| [4 · Gold Database](../../phase_04_database/reports/phase4_database_report.md) | Đã xác minh | 321/321 (100,0%) · gồm warm-up |
| [5 · Message Broker](../../phase_05_message_broker/reports/phase5_broker_report.md) | Đã xác minh | 552/552 (100,0%) · riêng Q1–Q6 đạt 456/456 |
| [6.0 · Khả thi phân tích](../../phase_06_analytics/reports/phase6_0_feasibility_report.md) | Đã kiểm chứng | 28 chức năng · 11 READY · 17 PARTIAL |
| [6.1 · Thiết kế truy vấn](../../phase_06_analytics/reports/phase6_1_query_design.md) | Đã kiểm chứng | AQ0–AQ8 · 31 kết quả tham chiếu · 20 kiểm thử đạt |
| [6.2 · Chuẩn bị công nghệ](../../phase_06_analytics/reports/phase6_2_technology_design.md) | IMPLEMENTED | V3 · 4 cấu hình benchmark, ChangeSet · [Dataset S/M/L](../../phase_06_analytics/reports/phase6_datasets.md) |
| [6.3 · Benchmark phân tích](../../phase_06_analytics/reports/phase6_progress.md) | Đã đo đủ lượt chính thức | B0 4/4 · pilot 12/12 · chính thức 120/120 |
| [6.4 · Chuẩn bị tích hợp](../../phase_06_analytics/reports/phase6_4_integration_design.md) | IMPLEMENTED | V3 · truy vấn qua engine, thử cục bộ AN1/AN2 · chưa tích hợp production |
| [7.0 · Kiến trúc và kế hoạch tích hợp](../../phase_07_integration/reports/phase7_progress.md) | Đã chốt thiết kế | HDFS 3 DataNode RF2 · Python + Polars · Flink · MongoDB · RabbitMQ · DuckDB |
| [7.7 · Tối ưu tích hợp](../../phase_07_integration/reports/phase7_7_progress.md) | Đang thực hiện | Profiling, kiểm tra tính đúng đắn và đo lại toàn hệ thống |
| 7.1–7.6 · Tích hợp và đo toàn hệ thống | Hoàn thành trên Docker | [1.000/1.000 bài](../../phase_07_integration/reports/phase7_6_system_benchmark.md) · [dựng lại 67 ngày](../../phase_07_integration/reports/phase7_3_batch_verification.md) · [7 dịch vụ](../../phase_07_integration/reports/phase7_5_recovery.md) · 28 chức năng |
| 8 · Triển khai và giám sát | Chưa chạy | Kiểm thử vận hành và theo dõi hệ thống |

## Phase 3 · Streaming

Cập nhật lúc 23:44:43 ngày 27/12/2026 giờ Việt Nam. Ghi nhận **2 lần thử lỗi**. Lượt thử lại cùng khóa chỉ tính một lần khi đạt.



| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | B7 | Tổng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| S0 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 6/6 | 53/53 |
| S1 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 6/6 | 53/53 |
| S2 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 6/6 | 53/53 |
| S3 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 6/6 | 53/53 |
| S4 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 6/6 | 53/53 |
| Tổng | 15/15 | 20/20 | 30/30 | 30/30 | 50/50 | 80/80 | 10/10 | 30/30 | 265/265 |

S0 Python tuần tự · S1 Multiprocessing · S2 Quix · S3 Spark · S4 Flink. Tỷ lệ tính theo lượt, thời lượng mỗi lượt có thể khác nhau.

## Phase 4 · Gold Database

**Đã kết thúc** từ bộ điều phối Phase 3 → 4. Bước ghi nhận gần nhất là `Completed`. Bộ điều phối chờ xác minh đủ Phase 3 và kiểm tra tài nguyên trước khi chạy Gold.

| Phiên gold1 | DuckDB | PostgreSQL | MongoDB |
|---|---:|---:|---:|
| Lượt chính thức đạt | 107/107 | 107/107 | 107/107 |

## Phase 5 · Message Broker

**Đã hoàn thành Phase 5** lúc 12:33 ngày 28/12/2026.

Phiên `msg8` · còn 0 lượt · 0 lượt lỗi đã ghi. [Hướng dẫn chạy](../../phase_05_message_broker/phase5/README.md) · [Ma trận](../../phase_05_message_broker/reports/phase5_benchmark_methodology.md).

| Cấu hình | Smoke | Pilot | Q0 | Q1–Q6 |
|---|---:|---:|---:|---:|
| kafka-baseline | 1/1 | 12/12 | 3/3 | 76/76 |
| kafka-durable | 1/1 | 12/12 | 3/3 | 76/76 |
| redpanda-durable | 1/1 | 12/12 | 3/3 | 76/76 |
| rabbitmq-durable | 1/1 | 12/12 | 3/3 | 76/76 |
| redis-baseline | 1/1 | 12/12 | 3/3 | 76/76 |
| redis-durable | 1/1 | 12/12 | 3/3 | 76/76 |
| **Tổng** | 6/6 | 72/72 | 18/18 | 456/456 |

## Phase 6 · Analytics

**Đã đo đủ lượt chính thức** · phiên `analytics-v3-02` · cập nhật 15:46:41 28/12/2026 (giờ Việt Nam)

Vòng tự động đạt **16/16** lượt.

**B0 4/4 · pilot 12/12 · chính thức 120/120**. Lỗi và timeout đã ghi nhận **3**.

Log gần nhất · `analytics-v3-02-1798446490871000000-official.log`

### Dữ liệu v3

| Tập | Vụ | Bài Gold | Dòng Silver | Trạng thái |
|---|---:|---:|---:|---|
| S | 1.496 | 3.228 | 238.106 | Đã kiểm tra |
| M | 5.000 | 10.788 | 795.808 | Đã kiểm tra |
| L | 15.000 | 32.365 | 2.387.425 | Đã kiểm tra |

### Từng công nghệ

| Công nghệ | B0 | Pilot | Chính thức | Lỗi / timeout |
|---|---:|---:|---:|---:|
| AN0 · MongoDB | 1/1 | 3/3 | 30/30 | 0 |
| AN1 · Parquet + Polars | 1/1 | 3/3 | 30/30 | 1 |
| AN2 · DuckDB | 1/1 | 3/3 | 30/30 | 0 |
| AN3 · ClickHouse | 1/1 | 3/3 | 30/30 | 2 |

### Tiến độ từng kịch bản

| Kịch bản | Tập | Người dùng | AN0 | AN1 | AN2 | AN3 |
|---|---|---:|---:|---:|---:|---:|
| B0 · Kiểm tra 31 mục và AQ8 | S | 1 | 1/1 | 1/1 | 1/1 | 1/1 |
| Pilot · B2+B4 · Truy vấn nóng | S | 1 | 1/1 | 1/1 | 1/1 | 1/1 |
| Pilot · B3 · Dashboard đồng thời | S | 4 | 1/1 | 1/1 | 1/1 | 1/1 |
| Pilot · B5 · Đồng bộ tăng dần | S | 1 | 1/1 | 1/1 | 1/1 | 1/1 |
| B1 · Truy vấn đầu tiên | S | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B2+B4 · Truy vấn nóng | S | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B3 · Dashboard đồng thời | S | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B3 · Dashboard đồng thời | S | 4 | 3/3 | 3/3 | 3/3 | 3/3 |
| B3 · Dashboard đồng thời | S | 8 | 3/3 | 3/3 | 3/3 | 3/3 |
| B4 · Mở rộng dữ liệu | M | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B4 · Mở rộng dữ liệu | L | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B5 · Đồng bộ tăng dần | S | 1 | 3/3 | 3/3 | 3/3 | 3/3 |
| B6 · Đọc và ghi | S | 4 | 3/3 | 3/3 | 3/3 | 3/3 |
| B7 · Nạp lại | S | 1 | 3/3 | 3/3 | 3/3 | 3/3 |

B2 trên S kiêm mốc B4. B7 của AN0 chỉ đo khởi tạo. Không cộng stress XL và các bước làm nóng.

### Dự kiến hoàn thành

Pilot dự báo khoảng 1.98 giờ cho toàn bộ vòng chính thức, chưa tính thời gian chờ và thử lại.
Bộ điều phối tự chạy đến hết pilot và lập báo cáo. Vòng chính thức cần chủ dự án duyệt.

[Chi tiết Phase 6](../../phase_06_analytics/reports/phase6_progress.md) · [Phương pháp](../../phase_06_analytics/reports/phase6_3_benchmark_methodology.md) · [Ma trận](../../phase_06_analytics/phase6/reports/matrix_v3.csv)

---

Nguồn gồm tiến độ Phase 3, trạng thái điều phối cục bộ và JSON kết quả từng lượt của Phase 4–6. GitHub hiển thị ảnh chụp tại lần push. Làm mới từ thư mục gốc bằng `python scripts/benchmark_progress.py --session msg8`. Thêm `--watch` để kiểm tra mỗi 30 giây trên máy, dừng bằng Ctrl+C hoặc tạo tệp `data_artifacts/benchmark_progress.stop`.
