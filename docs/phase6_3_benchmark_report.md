# Báo cáo chuẩn bị Analytics v3

**WAITING_FOR_EXECUTION** · Không có kết quả runtime toàn stack hoặc thứ hạng. Báo cáo này ghi nhận thay đổi phương pháp trước khi đo. Bản trước ở commit 531c59e, [ma trận cũ](../phase6/reports/matrix.csv) còn nguyên.

| Hạng mục | Trạng thái | Bằng chứng và việc còn lại |
|---|---|---|
| 6.2 | IMPLEMENTED | [5 adapter](phase6_2_technology_design.md), đồng bộ tăng dần, [dataset builder](phase6_datasets.md). Chưa tạo M/L v3 và khóa checksum mới. |
| 6.3 | WAITING_FOR_EXECUTION | [Ma trận và phương pháp](phase6_3_benchmark_methodology.md), [scoring](phase6_resources_scoring.md). Cần 5 lượt B0 và 15 pilot sau Phase 5. |
| 6.4 | IMPLEMENTED | [Service và API](phase6_4_integration_design.md). Chưa kết nối dashboard thật. |

66 kiểm thử nhẹ đạt, gồm xác minh 31 tệp reference v2 và các fixture cho Polars, DuckDB, workload nhiều điều kiện, cập nhật đồng thời, đo tài nguyên, resume và scoring. Kiểm cấu hình Compose cho 10 cặp engine và mode cho kết quả 8 CPU, 5.120 MiB mỗi cặp. Chưa xác minh thời gian, tải thực, pushdown connector, MongoDB, ClickHouse hay Trino bằng phép chạy chính thức.

## Checklist thực thi

- [ ] Phase 5 kết thúc, host và Docker đủ tài nguyên, cgroup v2 hoạt động, không còn container khác.
- [ ] Xác minh S, tạo M và L v3, xem checksum, payload, phân bố, dung lượng, dung lượng trống và lưu khóa trước khi mở phiên.
- [ ] Kiểm 31 mục và 12 bước AQ8 trên S cho cả năm ứng viên, gồm NULL, revision và replay.
- [ ] Kiểm kế hoạch truy vấn, độ trễ, CPU, RAM, I/O, swap, OOM, chi phí đồng bộ và độ ổn định pilot.
- [ ] Chủ dự án xem số mẫu, ước lượng, ngân sách, phạm vi B7, rubric, trọng số, ma trận và phê duyệt mã pilot.
- [ ] Chạy official sau duyệt. Giữ nguyên từng JSON, timeout và host log. Xác minh điểm và độ nhạy trước khi ra quyết định.

Rủi ro cần xử lý nếu gặp gồm giới hạn bộ nhớ khi tăng Silver, hard link trong filesystem Docker, connector chuyển kiểu và điều kiện pushdown, quyền system.part_log, phép đo đỉnh ngắn, đồng bộ một writer. Không tự giảm dữ liệu, đổi quota hoặc sửa pipeline A2. [Quy trình chạy và tiếp tục](../phase6/README.md).
