# Reliability và consistency

| Lỗi | Hành vi dự kiến | Khôi phục | Rủi ro mất dữ liệu | Xác minh ở Phase 7 |
|---|---|---|---|---|
| RabbitMQ redelivery | Lặp delivery ID | Đối chiếu khóa xử lý và ACK lại | Có nếu ACK quá sớm | Ngắt kết nối sau commit |
| RabbitMQ restart | Message đã confirm còn trong queue durable | Relay đối chiếu manifest, gửi lại phần chưa confirm | Mất volume hoặc broker chưa confirm | Dừng broker trước và sau confirm |
| Flink restart | Khôi phục state từ checkpoint hoàn tất | Replay nguồn và đối chiếu sink | Có nếu nguồn hết retention | Kill TaskManager giữa bước ghi |
| Checkpoint thất bại | Giữ checkpoint trước và không ACK trước commit | Retry checkpoint và reload state | Backlog tăng | Làm HDFS checkpoint tạm mất quyền ghi |
| HDFS unavailable | Ngừng publish và tạo backpressure | Phục hồi NameNode hoặc DataNode, kiểm tra manifest | Mất máy hoặc volume chung | Tắt DataNode và NameNode riêng |
| MongoDB unavailable | Giữ pending hoặc retry hữu hạn | Kiểm tra commit ID sau kết nối lại | ACK sớm nếu connector sai | Ngắt kết nối trước và sau transaction |
| Batch crash | Run chưa publish giữ trạng thái pending | Replay theo partition và revision | File mồ côi | Kill trong staging và sau commit |
| DuckDB sync crash | Transaction rollback hoặc checkpoint đã tiến | Đọc checkpoint trong DB và replay ChangeSet | Chậm dữ liệu | Kill trước và sau commit |
| Disk full | Dừng ghi và cảnh báo, giữ checkpoint trước | Giải phóng dung lượng có kiểm soát và retry | Có nếu retention xóa nguồn cần replay | Tiêm ENOSPC trên volume thử |
| OOM | Worker fail, transaction dở rollback | Giảm parallelism hoặc dời batch rồi resume | Backlog, commit không rõ | Ép trần RAM sandbox |
| Malformed article | Quarantine kèm provenance | Sửa parser rồi replay | Bỏ dữ liệu nếu thiếu raw | Fixture nội dung hỏng |
| Schema mismatch | Từ chối payload và lưu lý do | Adapter migration rồi replay | Delay hoặc thiếu trường nếu ép kiểu | Test version cũ, mới và không tương thích |
| Concurrent update | Revision fence từ chối snapshot cũ | Đọc lại vùng ảnh hưởng | Lost update nếu bỏ fence | Chèn stream trong lúc batch commit |
| Partial commit | Manifest hoặc transaction chưa publish bị bỏ qua | Dọn staging, đối soát outbox | Cross-store có thể tạm lệch | Crash ở từng ranh giới |
| Duplicate message | Khóa idempotent giữ một kết quả logic | ACK lại sau kiểm tra commit | Trùng hàng nếu khóa thiếu revision | Gửi lặp payload |
| Late arrival | Gắn nhãn late và đưa vào batch phù hợp | Replay partition liên quan | Ngoài retention cần backfill | Fixture trễ qua watermark |
| Replay | Ghi nhận revision đã áp dụng hoặc áp phần thiếu | Đối chiếu checksum và lineage | Trùng hoặc mất nếu replay sai epoch | Replay cùng epoch nhiều lần |
| Event merge/split | Associations, alias, tombstone và revision cùng commit | Replay ChangeSet nguyên khối | Projection có thể chậm | AQ8 cùng bài kiểm thử split và merge |

Mục tiêu at-least-once áp dụng cho broker sau publisher confirm, khi queue/volume tồn tại và dữ liệu còn trong retention. Effectively-once là kết quả nghiệp vụ quan sát được khi replay đi qua khóa idempotent và revision fence. Kiểm chứng xuyên sink ở 7.2 và 7.5. At-most-once xảy ra nếu ACK trước commit, là hành vi cần loại bằng fault test. MongoDB và DuckDB có transaction cục bộ. HDFS publish theo manifest. Dashboard đọc revision DuckDB đã commit và có eventual consistency với MongoDB. Khoảng trễ đo bằng revision gap và tuổi commit. Tính nhất quán end-to-end và các giới hạn phục hồi trên máy đích hiện UNVERIFIED.

## Risk register

| Rủi ro | Mức | Biện pháp | Mốc |
|---|---|---|---|
| Connector ACK trước khi nhiều sink sẵn sàng | Cao | Crash test với redelivery và dấu commit | 7.2 |
| Batch ghi đè stream mới hoặc merge/split làm mất association | Cao | Revision fence, rebase phạm vi bị sửa, kiểm tra lineage | 7.3 |
| Thiếu RAM khi batch và stream chạy đồng thời | Cao | Giới hạn worker, đo peak chung, batch admission và lịch bù | 7.1, 7.6 |
| RF3 cùng máy không bảo vệ lỗi host | Cao | Backup ngoài failure domain, thử khôi phục | 7.5 |
| Projection lag hoặc mất ChangeSet | Cao | Checkpoint, cảnh báo gap, rebuild snapshot | 7.4 |
| Sai khác version schema hoặc event ID | Cao | Golden fixture và schema compatibility test | 7.2–7.5 |
| Thiếu năng lực phân tích do chất lượng nguồn | Vừa | Giữ nhãn PARTIAL và công bố coverage | 7.4 |
| Thừa file nhỏ hoặc tăng disk do RF3 | Vừa | Theo dõi compaction, retention và disk watermark | 7.1, 7.6 |
