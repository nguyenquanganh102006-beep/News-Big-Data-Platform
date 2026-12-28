# Kế hoạch tích hợp Phase 7.1–7.6

Ước lượng theo ngày công một người, sẽ cập nhật sau smoke test trên máy đích. Paths dự kiến thể hiện phạm vi thay đổi. Mỗi phase cần bằng chứng lưu cùng commit và review trước khi chuyển tiếp.

| Phase | Mục đích và công việc | Vị trí dự kiến | Điều kiện nghiệm thu và bài kiểm thử | Rủi ro | Ước lượng |
|---|---|---|---|---|---:|
| 7.1 | Compose thống nhất, network riêng, config, secret, volume, init và profile A/B/C | Compose hiện tại, cấu hình hạ tầng, tests/integration | HDFS đủ 3 DataNode và block RF2, RabbitMQ durable, MongoDB transaction, Flink job mẫu, DuckDB writer và API health. Smoke trên volume riêng và restart giữ state | RAM, pin version, init race | 2–3 |
| 7.2 | Relay Bronze sang RabbitMQ, checkpoint/ACK Flink, ghi Silver, matching nhẹ V2 và sink MongoDB | Adapter trong src, Flink job từ benchmark Phase 3, tests/integration | So output với V2 trên golden fixtures, kiểm tra duplicate, late, DLQ, retry, crash trước và sau commit, checkpoint restore | Connector, skew, cross-sink replay | 4–6 |
| 7.3 | Batch incremental, L1, L2 chuyên sâu, fence, merge/split và backfill | Entry point batch A2, các module nghiệp vụ và writer chung | Chạy cả hai luồng trên cùng bài, giữ stream mới khi batch rebase, merge/split có lineage, retry partition không publish dở | Transaction lớn, matching scope | 4–6 |
| 7.4 | Snapshot và ChangeSet MongoDB sang DuckDB, API, freshness, UI mapping | Adapter AN2 và synchronization Phase 6, API và dashboard | AQ8 và 12 loại thay đổi đạt, checksum snapshot, restart và rebuild, 28 chức năng giữ nhãn chất lượng | Lag, writer concurrency, schema | 3–5 |
| 7.5 | Golden dataset, E2E, reconciliation, fault injection, recovery, hồi quy | tests/integration, fixtures cố định, báo cáo nghiệm thu | So kết quả với A2, kiểm tra manifest và checkpoint, chạy toàn bộ failure matrix và lưu RPO/RTO đo thật | Drift golden, fault cả host | 3–5 |
| 7.6 | Đo toàn hệ thống với tải thường, backlog và batch chạy cùng stream | Bộ đo tích hợp và thư mục báo cáo Phase 7 | Đo throughput, latency, CPU/RAM/disk, backlog, dashboard, freshness, consistency và recovery. Công bố config, dữ liệu, số lặp và các lần lỗi | Tải máy nền, thiếu disk | 2–4 |

## Integration dependency matrix

| Phase | Phụ thuộc | Có thể chuẩn bị song song | Điều kiện chuyển |
|---|---|---|---|
| 7.1 | Duyệt 7.0 | Golden fixture và test plan | Smoke toàn stack đạt, cả profile chạy được |
| 7.2 | 7.1 và thiết kế message | API read contract | Stream parity, crash và ACK test đạt |
| 7.3 | 7.1 và hợp đồng MongoDB/Gold của 7.2 | Audit batch và test local | Reconciliation stream–batch đạt |
| 7.4 | 7.1 và outbox contract của 7.2–7.3 | Mapping AN2, API fixtures | Projection correctness và freshness có bằng chứng |
| 7.5 | 7.2–7.4 | Chuẩn bị fault harness | Pass E2E, dữ liệu nhất quán sau recovery |
| 7.6 | 7.5 và chốt workload | Chuẩn bị bảng và chart | Kết quả có thể tái lập, hệ thống đủ tài nguyên hoặc giới hạn được ghi nhận |

## Chuẩn đo 7.6

Đo từ thời điểm raw publish đến khi serving và analytics nhận thấy revision, đo tuổi backlog và thời gian xả backlog sau lỗi. Tách latency query dashboard và độ trễ projection. Đo RSS và I/O từng service cùng peak toàn stack. So profile B và C theo cùng dữ liệu và tải, ghi riêng startup, warm-up, recovery và thời gian steady state. SLO chính thức OPEN DECISION sau smoke và workload pilot.
