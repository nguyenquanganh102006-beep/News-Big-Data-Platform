# Phase 7.7 · Tối ưu tích hợp và kiểm tra tính đúng đắn

Mốc nghiệp vụ giữ nguyên ở `d2d0e4619fbd68e17ca34068b4ef5a31c20ec518`. Dùng Docker Desktop 16 CPU logic, 7,61 GiB RAM. Dữ liệu thử nghiệm dùng volume riêng. Không thay đổi WSL hay kho chính. Baseline và pilot đến hết 7.7.3 dùng RF3. Từ thử lỗi 7.7.4, dùng RF2 trên 3 DataNode. Không tính speedup giữa hai mức replication.

| Hạng mục | Trạng thái | Bằng chứng hoặc điều kiện |
|---|---|---|
| 7.7.0 Profiling | [Đã đo 1.000/1.000](phase7_7_baseline_profiling.md) | [Phương pháp](phase7_7_benchmark_methodology.md) · Flink job `ca23bc3adb91e945354be34fd6347799` |
| 7.7.1 Streaming | [Pilot 11/11](phase7_7_stream_optimization.md) | 4 tác vụ, 2 worker, 16 bài, 250 ms |
| 7.7.2 Matching | [Khớp 32 revision](phase7_7_matching_optimization.md) | Giảm chuẩn bị DuckDB, thời gian đọc cần kiểm tra lại ở B4 |
| 7.7.3 Storage | [Đạt pilot](phase7_7_storage_optimization.md) | 32 → 11 shard, kiểm tra đọc v1/v2 và compaction |
| 7.7.4 RabbitMQ | [B6 đạt 6/6](phase7_7_broker_validation.md) | 204/204 tin có commit, sau phục hồi 140/140 tệp RF2 |
| 7.7.5 Serving và backup | [API revision 33](phase7_7_serving.md) và [khôi phục revision 67](phase7_7_backup.md) đạt | Lịch sao lưu hằng ngày mới kiểm thử bằng fixture |
| 7.7.6 Tài nguyên | Đang thu số liệu | Giới hạn theo container và theo Docker |
| 7.7.7 Regression | Đang kiểm tra | B0 phải đạt trước khi công bố hiệu năng |
| 7.7.8 Benchmark | [B3 và B5 đã đo](phase77/loadrf2/README.md), B6 đạt, [đã chọn tập B4](profile_history.md) | B1 đã khởi chạy. Còn B2, nạp và đo B4, so sánh B7 |

Trong lượt B3, 18 commit streaming xảy ra trong 5,92 giây batch xử lý. Batch gặp một xung đột revision và thành công khi thử lại. Mỗi chế độ chỉ có một lượt nên chưa thể kết luận chạy thêm batch làm tăng tốc streaming.

Ở B5, 761/761 truy vấn trong các khoảng chạy chung đều trả kết quả nhưng đều chậm hơn revision Gold tại lúc gửi. DuckDB khớp MongoDB ở cuối cả ba lượt. Đây là độ trễ cập nhật cần theo dõi khi có tải, chưa đủ cơ sở cam kết dữ liệu tức thời.

Kiểm tra trực tiếp ngày 28/12/2026 trên cụm thử lỗi `a2phase7-bench-fault77` với 1 NameNode và 3 DataNode. Sau khi chuyển một tệp metadata checkpoint cũ từ RF3 về RF2, `hdfs fsck /a2 -files` ghi nhận 65 tệp, trung bình 2,0 bản sao/block, trạng thái HEALTHY. Số tệp thay đổi theo checkpoint. Không sửa dữ liệu của các phép đo trước.

Chạy `python -m phase7.check_rf2` khi cụm ổn định. Lệnh chỉ đọc báo cáo fsck từ NameNode cổng 19877, kiểm tra từng tệp dưới `/a2` kể cả checkpoint Flink, hệ số mặc định, trung bình thực tế và block thiếu, thừa hoặc lỗi. Khi đang thử tắt DataNode, đợi cụm phục hồi trước khi kiểm tra.

Chưa chuyển Phase 8.
