# Streaming Contract

## Bàn giao Bronze → RabbitMQ → Flink

Crawler ghi raw trên HDFS trước khi công bố manifest. Publisher đọc manifest đã commit theo vị trí ổn định, gửi persistent message tới durable queue, đợi publisher confirm rồi ghi checkpoint outbox. Khi mất confirm, gửi lại cùng ID. Thiết kế at-least-once, cần kiểm thử trên connector thực.

| Trường | Hợp đồng mục tiêu |
|---|---|
| schema_version | Envelope v1 hiện có trong `src/a2/producer.py::publish_bronze`. Phiên bản mới thêm trường tương thích và có adapter đọc v1 |
| article | Payload chuẩn Bronze theo `src/config/schemas.py`, giữ title/description/content/link/pub_date, nguồn, ngôn ngữ và metadata thu thập |
| bronze_reference, bronze_sha256 | Manifest, file, ordinal ổn định và checksum. Tham chiếu lịch sử vẫn có thể giải |
| sent_at, observed_at | Timestamp UTC gửi và ghi nhận bản chụp. Không dùng để thay publication time |
| message_id | ID giao vận xác định từ namespace Bronze và định danh quan sát đã commit. Cùng lần giao lại có cùng ID và cùng bytes. Envelope v1 cũ dùng adapter tái tạo từ tham chiếu |
| article_key, input_fingerprint | Xác thực bằng `normalize_article`, `clean_article` và `State.signature`, bảo toàn nguồn + normalized_url. Fingerprint phải tính sau khi chọn body/phiên bản |
| event_id | Chỉ có sau quyết định L2. Giữ UUID5 theo anchor article trong `src/events/repository.py::save_assignment` |

Flink keyBy(article_key) để xử lý các phiên bản theo khóa. Publication time dùng cho cửa sổ ứng viên. Observed time quyết định stale capture và giữ body theo `State.ingest`. Hai article_key có thể cùng sự kiện. Commit Gold có một writer logic hoặc điều phối liên vùng bằng CAS và retry trên ứng viên mới nhất. Bài đã commit phải hiện trong candidate store trước quyết định tiếp theo có khả năng chồng lấn. Parallelism khởi đầu phần feature là 2, xác minh oracle và RAM trước khi tăng. Giữ logic ứng viên 4 giờ và past_only trong `src/a2/gold.py::match`. Kafka, HTTP inbox và staged FIFO của benchmark S4 là tham chiếu hành vi tại `phase3/v2/a2/engines/FlinkV2.java` và `phase3/v2/a2/README.md`.

## State, checkpoint và lỗi

- Keyed state giữ phiên bản mới nhất, watermark, trạng thái payload và lệnh đang chờ. Durable inbox hoặc nguồn replay dựa trên Bronze giữ bằng chứng vượt quá TTL state. Flink checkpoint đặt trên HDFS với phiên bản serializer và job UID ổn định.
- Watermark event time dùng published_at UTC. Khoảng out-of-orderness, TTL, idle timeout, checkpoint interval và số slot là OPEN DECISION sau smoke test. Timer theo đồng hồ xả hàng chờ dù nguồn idle. Watermark ước lượng tiến độ, không thay cutoff 4 giờ và không loại bài muộn.
- Commit boundary đề xuất là Silver manifest đã bền vững, sink MongoDB đã commit article/event/association/outbox và receipt ID trong transaction. RabbitMQ ack sau receipt bền vững và bàn giao checkpoint có thể phục hồi. Có thể triển khai inbox bền vững trước broker ack nếu chứng minh replay từ inbox qua cả hai sink. Không có giao dịch xuyên RabbitMQ, HDFS và MongoDB đã được xác minh.
- Retry có backoff và giới hạn in-flight/prefetch. Khi sink chậm, giảm hoặc ngừng pull và theo dõi backlog, tuổi message, lag watermark và checkpoint. Retryable error giữ message có thể replay. Poison message hoặc schema không hỗ trợ lưu DLQ gồm reason, original ID, schema, Bronze ref và số lần thử. Ack sau ghi quarantine xác nhận bền vững. Replay giữ ID cũ trừ khi sửa payload thì publish một revision mới.
- Idempotency lưu unique message receipt và unique article revision/fingerprint, so fingerprint khi gặp lại ID. Đây là chống thi hành lại cùng message. L1 so nội dung giữa các bài riêng chỉ thực hiện trong Batch. Stream có `is_duplicate=false`, `duplicate_status=unchecked`.
- Điều kiện hiệu lực của kết quả provisional gồm input fingerprint và revision. Nếu cùng message đã commit, replay chỉ khôi phục checkpoint/ACK. Nếu cùng bài có body sửa, xử lý lại phiên bản và tính lại liên kết. HDFS manifest orphan có thể truy vết hoặc dọn theo kế hoạch retention sau xác minh.

## Định tuyến theo quyết định

| Tình huống | Hành động |
|---|---|
| Bài thuộc sự kiện có sẵn | Giữ event_id, upsert liên kết, áp dụng aggregation cũ, tăng revision và ghi ChangeSet |
| Có thể tạo sự kiện mới | Tạo provisional theo quy tắc anchor, quyết định hiện hành và cập nhật index ngay trước bài tiếp theo |
| Thiếu bằng chứng | Ghi review với lý do và confidence hiện có. Nhãn loại vẫn về Silver để audit |
| Đến muộn | Ghi Silver với provenance, dùng candidate policy 4 giờ quanh ngày xuất bản và chuyển late/revisit cho Batch. Không thay timestamp theo thời điểm ingest |
| Batch hiệu chỉnh | Batch commit revision có CAS và sửa liên kết/tombstone. Stream đọc revision mới, phát lại kết quả chỉ khi input còn phù hợp |

Mục tiêu là giao ít nhất một lần và kết quả hữu hiệu một lần nhờ receipt và unique constraints. Test mất confirm, crash trước/sau transaction, replay offset, stale capture, DLQ, HDFS/Mongo outage và hai khóa cùng sự kiện là cổng Phase 7.2.
