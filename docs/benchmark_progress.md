# Tiến độ benchmark kiến trúc A2

Cập nhật **22:36:32 · 27/12/2026** · Giờ Việt Nam

| Giai đoạn | Trạng thái | Kết quả hoặc phạm vi |
|---|---|---|
| 0 · Phân tích và chuẩn hóa | Hoàn thành | [347 miền](benchmark/phase_0_1_data_and_system_analysis.md) · [13.940 lịch sử, 3.211 mới, 5.148 stress](benchmark/phase_0_2_methodology.md) |
| 1 · Lưu trữ | Hoàn thành | [HDFS 1 NameNode, 3 DataNode, RF2, ORC Snappy](benchmark/phase_1_final/report.md) · xác nhận 2/2 |
| 2 · Batch | Hoàn thành | [B0 Python + Polars](benchmark/phase_2/v2/report.md) đạt 8/8 ở 5 GiB. [7 lượt hết RAM](benchmark/phase_2/v2/retries.md) đạt khi chạy lại bỏ trần |
| [3 · Streaming](../phase3/v2/a2/reports/progress.md) | **Đang chạy** | **235/265 (88,7%)** · còn 30 lượt |
| [4 · Gold Database](phase4_database_report.md) | Chờ Phase 3 | 0/321 (0,0%) · gồm warm-up |
| [5 · Message Broker](phase5_broker_report.md) | Chờ Phase 3 và 4 | 0/552 (0,0%) · riêng Q1–Q6 đạt 0/456 |
| 6 · Analytics & Query | Chưa chốt | Truy vấn thống kê, tìm kiếm và cache |
| 7 · Tích hợp | Chưa chạy | Kiểm tra toàn luồng với các công nghệ được chọn |
| 8 · Triển khai và giám sát | Chưa chạy | Kiểm thử vận hành và theo dõi hệ thống |

## Phase 3 · Streaming

Cập nhật lúc 22:36:29 ngày 27/12/2026 giờ Việt Nam. Ghi nhận **2 lần thử lỗi**. Lượt thử lại cùng khóa chỉ tính một lần khi đạt.

Đang đo `a2v2-S0-B7-Normal-1-8-016fd25933`.

Còn khoảng 02:21:29 nếu chạy liên tục. Dùng trung bình lượt đã đo cùng cấu hình và tải, hoặc ước tính pilot khi chưa có lượt tương ứng. Tính trọn lượt đang đo, chưa tính thời gian thử lại.

Có 14 cảnh báo trên các lần thử đã ghi. Ngưỡng gồm OOM, dùng swap, RAM đỉnh trên 90% hạn mức, CPU trung bình trên 7,6 lõi hoặc throttling lũy kế trên một giây.

| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | B7 | Tổng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| S0 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 0/6 | 47/53 |
| S1 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 0/6 | 47/53 |
| S2 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 0/6 | 47/53 |
| S3 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 0/6 | 47/53 |
| S4 | 3/3 | 4/4 | 6/6 | 6/6 | 10/10 | 16/16 | 2/2 | 0/6 | 47/53 |
| Tổng | 15/15 | 20/20 | 30/30 | 30/30 | 50/50 | 80/80 | 10/10 | 0/30 | 235/265 |

S0 Python tuần tự · S1 Multiprocessing · S2 Quix · S3 Spark · S4 Flink. Tỷ lệ tính theo lượt, thời lượng mỗi lượt có thể khác nhau.

## Phase 4 · Gold Database

**Có tín hiệu** từ bộ điều phối Phase 3 → 4. Bước ghi nhận gần nhất là `phase3-resume`. Bộ điều phối chờ xác minh đủ Phase 3 và kiểm tra tài nguyên trước khi chạy Gold.

| Phiên gold1 | DuckDB | PostgreSQL | MongoDB |
|---|---:|---:|---:|
| Lượt chính thức đạt | 0/107 | 0/107 | 0/107 |

## Phase 5 · Message Broker

Phiên `msg1` · 0 lượt lỗi ở lần thử gần nhất. [Hướng dẫn chạy](../phase5/README.md) · [Ma trận](phase5_benchmark_methodology.md). Phase 5 cần khởi chạy riêng sau Phase 4.

| Cấu hình | Smoke | Pilot | Q0 | Q1–Q6 |
|---|---:|---:|---:|---:|
| kafka-baseline | 0/1 | 0/12 | 0/3 | 0/76 |
| kafka-durable | 0/1 | 0/12 | 0/3 | 0/76 |
| redpanda-durable | 0/1 | 0/12 | 0/3 | 0/76 |
| rabbitmq-durable | 0/1 | 0/12 | 0/3 | 0/76 |
| redis-baseline | 0/1 | 0/12 | 0/3 | 0/76 |
| redis-durable | 0/1 | 0/12 | 0/3 | 0/76 |
| **Tổng** | 0/6 | 0/72 | 0/18 | 0/456 |

---

Nguồn gồm tiến độ Phase 3, trạng thái điều phối cục bộ và JSON kết quả từng lượt của Phase 4–5. GitHub hiển thị ảnh chụp tại lần push. Làm mới từ thư mục gốc bằng `python scripts/benchmark_progress.py --session msg1`. Thêm `--watch` để kiểm tra mỗi phút trên máy, dừng bằng Ctrl+C hoặc tạo tệp `data_artifacts/benchmark_progress.stop`.
