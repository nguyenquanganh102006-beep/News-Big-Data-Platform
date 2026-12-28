# Tiến độ Phase 7

| Phase | Trạng thái | Bằng chứng |
|---|---|---|
| 7.0 | Đã bàn giao thiết kế | [Kiến trúc](phase7_0_architecture_contract.md) · [Audit](phase7_0_repository_audit.md) · [Đối chiếu A2](phase7_0_a2_compatibility.md) |
| 7.1 | Smoke hạ tầng đạt | Block HDFS đủ 3 replica, MongoDB transaction đạt, RabbitMQ sẵn sàng và Flink WordCount kết thúc |
| 7.2 | Đã chạy xuyên luồng | [Streaming](phase7_2_stream_validation.md), redelivery và DLQ. Cần đối chiếu đầy đủ với V2 |
| 7.3 | Pilot đạt | Batch và Streaming chạy đồng thời ở C-03. Replay sau restore giữ revision 129. Chưa xác minh hết split/merge và backfill |
| 7.4 | Projection và API qua smoke | AQ8 qua 12 bước thay đổi. MongoDB → DuckDB → HTTP qua 3 revision. Cần kiểm đủ 28 chức năng |
| 7.5 | Đang kiểm chứng | Phục hồi checkpoint 553 và kiểm tra lại một bài đạt. Còn các tình huống trong [ma trận lỗi](phase7_0_reliability_design.md) |
| 7.6 | Đã có pilot | [Kết quả B và C](phase7_6_system_benchmark.md). Cần thêm tải duy trì và mẫu đo P99 |

[Kế hoạch](phase7_integration_plan.md) · [Nghiệm thu](phase7_acceptance_criteria.md)

[Streaming](phase7_0_streaming_contract.md) · [Batch](phase7_0_batch_contract.md) · [Medallion](phase7_0_medallion_contract.md) · [MongoDB](phase7_0_mongodb_contract.md) · [DuckDB](phase7_0_duckdb_contract.md) · [Tài nguyên](phase7_0_resource_plan.md) · [Reliability](phase7_0_reliability_design.md)
