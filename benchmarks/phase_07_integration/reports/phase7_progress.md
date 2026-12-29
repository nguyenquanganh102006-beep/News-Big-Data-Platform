# Tiến độ Phase 7

| Phase | Trạng thái | Bằng chứng |
|---|---|---|
| 7.0 | Đã bàn giao thiết kế | [Kiến trúc](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_architecture_contract.md) · [Audit](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_repository_audit.md) · [Đối chiếu A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_a2_compatibility.md) |
| 7.1 | Smoke hạ tầng đạt | Block HDFS đủ 3 replica, MongoDB transaction đạt, RabbitMQ sẵn sàng và Flink WordCount kết thúc |
| 7.2 | Đã chạy xuyên luồng | [Streaming](phase7_2_stream_validation.md), redelivery và DLQ. Khôi phục state 17.595 byte từ checkpoint 1018 |
| 7.3 | Đối soát đạt | [65 ngày backfill](phase7_3_batch_verification.md), 14 chuyển trạng thái ghép, tách và thay bài đại diện. Đã kiểm tra xung đột khi hai luồng cùng chạy |
| 7.4 | Đạt kiểm tra HTTP | [28 chức năng](phase7_4_capabilities.md), AQ8 qua 12 bước. 17 chức năng còn hạn chế theo chất lượng dữ liệu |
| 7.5 | Đã thử lỗi trên Docker | [7 dịch vụ](phase7_5_recovery.md) mỗi lượt đạt đủ 24/24 bài. Lần tắt DataNode đầu cần phục hồi thủ công. Có thử ENOSPC và OOM riêng |
| 7.6 | Đã đo tải dồn và tải theo đợt | [1.000/1.000 khóa RSS](phase7_6_system_benchmark.md) · sau Batch, đối chiếu 10/10 tập thành viên sự kiện liên quan |

**Hoàn thành Phase 7 trên Docker một máy ngày 28/12/2026.** Dựng lại 67 ngày trong kho thử nghiệm và phát lại cho kết quả trùng khớp trên 1.226 khóa catalog, 22 bài Gold, 12 sự kiện, 14 liên kết và 8 bài chờ duyệt. Các số này gồm cả dữ liệu kiểm thử. Sau lượt kiểm tra cuối, MongoDB và DuckDB cùng revision 1485.

[Giới hạn tài nguyên thực đo](runtime.json) áp dụng cho Docker Desktop 16 CPU, 7,61 GiB. Dashboard chạy kiểm thử trên máy chủ. Chưa chuyển dữ liệu production, chưa xác nhận SLO dài hạn hoặc khả năng chịu lỗi nhiều máy.

[Kế hoạch](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_integration_plan.md) · [Nghiệm thu](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_acceptance_criteria.md)

[Streaming](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_streaming_contract.md) · [Batch](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_batch_contract.md) · [Medallion](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_medallion_contract.md) · [MongoDB](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_mongodb_contract.md) · [DuckDB](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_duckdb_contract.md) · [Tài nguyên](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_resource_plan.md) · [Reliability](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_reliability_design.md)
