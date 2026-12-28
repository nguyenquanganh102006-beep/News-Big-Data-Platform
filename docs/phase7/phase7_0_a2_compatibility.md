# A2 ban đầu, hiện tại và mục tiêu

Mốc A2 ban đầu có thể kiểm chứng là `62d34e3` qua `git show 62d34e3:src/a2/runtime.py`. Các mốc sau đó gồm `7623ef4` tích hợp matching, `13cbf69` mở rộng song ngữ, `63fc5b4` xử lý gia tăng, `46cbb05` phục hồi và `efbf598` chu kỳ Batch 24 giờ.

Các thay đổi đã kiểm chứng trong môi trường benchmark gồm `041f289` lưu trữ ORC Snappy RF2, `7bc8dd6` Python + Polars Batch, `dd62e3c` Streaming V2 với oracle A2, `62b5502` Gold, `3c93f83` broker và `68ccbf1` analytics. Cấu hình HDFS mục tiêu RF2 theo quyết định cập nhật Phase 7.7. Kết quả xác nhận cuối Phase 1 sử dụng RF2.

| Nghiệp vụ | A2 ban đầu | Hiện tại và căn cứ | Mục tiêu | Khác biệt và ảnh hưởng | Hành động |
|---|---|---|---|---|---|
| Thu thập | `runtime.crawl_once` RSS | `src/a2/runtime.py::crawl_once`, `src/a2/producer.py::publish_bronze` | RSS/HTML → HDFS Bronze → RabbitMQ | Thay giao vận và cơ chế tiến độ | Dùng lại adapter nguồn, thêm manifest và publish confirms |
| Raw | Snapshot file, tham chiếu Bronze trong Kafka | `producer.publish_bronze` tạo envelope v1 chứa article và tham chiếu | ORC Snappy trên HDFS, provenance cấp dòng | Replay từ snapshot đã commit | Duy trì khả năng đọc lịch sử cũ |
| Chuẩn hóa | `State.ingest` | `src/a2/state.py::State.ingest` gọi `normalize_article` và `clean_article` | Mã nghiệp vụ cũ, adapter Flink | Đổi cơ chế state | Oracle cùng khóa nguồn và URL |
| Làm sạch | Sau chuẩn hóa | `src/streaming/pipeline.py::clean_article`, giữ body ở bản cập nhật RSS rỗng trong `State.ingest` | Giữ quy tắc làm sạch và ưu tiên bản chụp | Backend khác có thể chọn sai phiên bản | Test RSS/HTML lệch thứ tự |
| L1 | `processing.prepare` trên catalog trước materialize | `src/a2/windows.py::silver_rows` điền mặc định unchecked cho stream, batch gọi history_duplicates | Chỉ Python + Polars Batch | Gold tạm có thể có nhiều bài giống nội dung | Đối soát theo duplicate group khi batch publish |
| Trích xuất | Sau phân loại trong `processing.process_rows` | `process_rows` có thể lấy HTML, phân loại lại, rồi `extract_frame` | Chia sẻ logic Việt/Anh; cache có dấu vết | Kết quả phụ thuộc body evidence | So input fingerprint và processing version |
| Lọc tai nạn | Trước extraction, sau dedup dùng chung | `process_rows` gọi classify_article. Stream bỏ L1. Nhãn có accident/review/loại | Giữ thứ tự và nhãn hiện hành | Khác biệt L1 giữa hai nhánh là chủ ý | Regression nhãn và lý do review |
| L2 nhẹ | Ghi vào Gold từ catalog A2 | `windows.stream_changes` gọi apply_gold với 4 giờ. V2 chọn ứng viên từng bài, past_only | Flink điều phối theo V2 | Chạy song song có thể sinh hai sự kiện nếu cả hai cùng đọc snapshot cũ | Tuần tự commit quyết định Gold, song song feature extraction |
| L2 chuyên sâu | Nhánh Batch dùng chung logic MatchingService | `batch_changes` chạy 72 giờ, revisit và reconcile theo thay đổi | Dùng lại logic Batch Python | Publish qua Mongo thay vì DuckDB file transaction | Kiểm thử late/revisit và lịch 24 giờ |
| Bài chuẩn | Bản duy nhất theo khóa, giữ bài không duplicate vào Gold | `gold.apply_gold` lọc accident và không duplicate | Canonical article là article_key được chọn từ group L1 | Promote hoặc remove cần cập nhật liên kết | Patch có revision và lineage |
| Sự kiện chuẩn | `CanonicalRepository`, `ProvisionalRepository` | `events/repository.py::save_assignment` sinh UUID5 từ bài neo. `gold.match` giữ config_id và model fingerprint | Giữ quy tắc ID, anchor và confidence | Merge/split đổi membership, có thể đổi ID theo neo | Dùng ChangeSet gồm sự kiện và liên kết, giữ tombstone |
| Lưu trữ | File + DuckDB + Kafka | `State` DuckDB giữ journal, `publish` materialize dashboard; ORC/HDFS trong benchmark | HDFS Bronze/Silver, MongoDB Gold, DuckDB analytics | Cần migrate quyền ghi và checkpoint | Xác minh replay từ Bronze trước khi chuyển |
| Phân tích | Dashboard snapshot | `src/a2/publish.py::publish`, Phase 6 adapter AN2 và AQ8 | DuckDB nhận projection MongoDB | Có độ trễ đồng bộ đo được | Đối chiếu revision và kiểm thử AQ8 |

Thứ tự khóa ở mức nghiệp vụ

- Stream V2 dùng Bronze → normalize/clean → chọn phiên bản → phân loại, làm giàu và phân loại lại nếu có thêm bằng chứng → extract → Silver → L2 nhẹ → Gold.
- Batch gia tăng dùng journal Bronze đã chuẩn hóa → L1 trên historical context, có thể mượn body Silver đã xác minh fingerprint → phân loại/extract mới hoặc tái sử dụng feature hợp lệ → Silver Batch → L2 chuyên sâu → canonical và đối soát.
- `phase3/v2/a2/README.md` và `worker.py` là căn cứ cho V2. Engine S4 chạy Kafka và HTTP/inbox trong benchmark. RabbitMQ → Flink → MongoDB còn UNVERIFIED. Việc thay nguồn/sink phải so với oracle, giữ cả review và watermark.
