# Phase 7.7 · Tối ưu tích hợp và kiểm tra tính đúng đắn

Mốc nghiệp vụ giữ nguyên ở `d2d0e4619fbd68e17ca34068b4ef5a31c20ec518`. Dùng Docker Desktop 16 CPU logic, 7,61 GiB RAM. Dữ liệu thử nghiệm dùng volume riêng. Không thay đổi WSL hay kho chính. Baseline và pilot đến hết 7.7.3 dùng RF3. Từ thử lỗi 7.7.4, dùng RF2 trên 3 DataNode. Không tính speedup giữa hai mức replication.

| Hạng mục | Trạng thái | Bằng chứng hoặc điều kiện |
|---|---|---|
| 7.7.0 Profiling | [Đã đo 1.000/1.000](phase7_7_baseline_profiling.md) | [Phương pháp](phase7_7_benchmark_methodology.md) · Flink job `ca23bc3adb91e945354be34fd6347799` |
| 7.7.1 Streaming | [Pilot 11/11](phase7_7_stream_optimization.md) | 4 tác vụ, 2 worker, 16 bài, 250 ms |
| 7.7.2 Matching | [Khớp 32 revision](phase7_7_matching_optimization.md) | Giảm chuẩn bị DuckDB, thời gian đọc cần kiểm tra lại ở B4 |
| 7.7.3 Storage | [Đạt pilot](phase7_7_storage_optimization.md) | 32 → 11 shard, kiểm tra đọc v1/v2 và compaction |
| 7.7.4 RabbitMQ | Chưa kiểm chứng lại | Xác nhận ACK, restart và replay |
| 7.7.5 Serving và backup | Chưa nghiệm thu | Phục hồi độc lập và tra cứu MongoDB |
| 7.7.6 Tài nguyên | Đang thu số liệu | Giới hạn theo container và theo Docker |
| 7.7.7 Regression | Đang kiểm tra | B0 phải đạt trước khi công bố hiệu năng |
| 7.7.8 Benchmark | Chưa chạy bản tối ưu | B1–B7, so sánh cùng trạng thái đầu |

Chưa chuyển Phase 8.
