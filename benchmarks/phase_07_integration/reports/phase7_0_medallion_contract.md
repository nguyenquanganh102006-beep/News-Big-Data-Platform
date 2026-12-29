# Medallion Data Contract

| Thuộc tính | Bronze | Silver | Gold |
|---|---|---|---|
| Purpose | Bằng chứng nguồn bất biến | Phiên bản article đã normalize/clean, label và feature có provenance | Quyền quyết định hiện hành về bài chuẩn, sự kiện, liên kết và review |
| Schema | Envelope chứa raw article theo `src/config/schemas.py`, capture metadata, source và link | article_key, normalized_url, source/language, published_at UTC, observed_at, fingerprint, processing_version, label/evidence, extraction fields, dedup status và provenance | Article, event, article-event association, review, duplicate group, revision/outbox và tombstone theo DDL nghiệp vụ `src/events/repository.py` |
| Storage | HDFS | HDFS | MongoDB authority. DuckDB giữ analytical projection |
| Format | ORC + Snappy và manifest. Raw JSON cũ đọc bằng adapter | ORC + Snappy và manifest. Đọc local Parquet lịch sử khi migrate | BSON documents. Bản sao HDFS nếu có chỉ phục vụ lưu trữ/rebuild |
| Partition | UTC theo ngày quan sát/crawl, compaction theo manifest | Stream ngày/giờ UTC theo publication time. Batch ngày UTC theo publication time | Khóa và index theo truy vấn, chưa cần sharding trên máy cá nhân |
| Primary identity | Bronze observation ID từ manifest + logical ordinal ổn định và hash kiểm tra | article_key + input_fingerprint + processing_version + branch | article_key; event_id theo UUID5 anchor; một liên kết hiện hành mỗi article_key |
| Producer | Crawler | Flink và Python + Polars Batch | Gold writer thông qua lệnh từ stream/batch |
| Consumer | Outbox publisher, batch registry và replay | Batch, Gold writer và audit | Serving API, ChangeSet reader, DuckDB và đối soát |
| Write mode | Append, compaction qua manifest mới | Append phiên bản và publish manifest, con trỏ revision current | Transactional upsert, tombstone và outbox |
| Version | schema_version, snapshot ID/checksum | processing_version, manifest generation, input lineage | revision tăng dần, schema_version, command/commit ID |
| Retention | OPEN DECISION. Giữ nguồn phục hồi và dữ liệu cũ cho đến quyết định | OPEN DECISION. Giữ manifest và phiên bản được Gold tham chiếu | OPEN DECISION. Tối thiểu giữ outbox/tombstone tới khi mọi projection vượt watermark và restore đã kiểm chứng |
| Recovery | Restore manifest và snapshot rồi replay | Tạo lại từ Bronze với đúng version, lưu kết quả khác biệt nếu model đổi | Restore backup Mongo và replay outbox/command có thẩm quyền; rebuild DuckDB từ Mongo |

Replication mục tiêu RF2 trên ba DataNode cùng máy. Kết quả xác nhận Phase 1 dùng RF2. Phân vùng, chi phí và recovery ở RF2 cho toàn bộ stack còn UNVERIFIED.

## Quan hệ và quyền sở hữu

Raw article biểu diễn một lần quan sát. Nhiều quan sát có thể quy về một normalized article_key. L1 tạo duplicate group gồm các article_key và chọn canonical article theo quy tắc hiện hành. L2 ghép bài đủ điều kiện vào event bằng association. Canonical event do Gold writer publish và có thể được Batch chỉnh sửa/tách/gộp. Duplicate group, event group và association là các quan hệ riêng.

| Dữ liệu | Nguồn có thẩm quyền | Quyền ghi và đọc |
|---|---|---|
| Raw/manifest | HDFS Bronze | Crawler ghi, publisher và batch đọc |
| Feature article theo version | HDFS Silver | Stream và Batch ghi vào nhánh riêng, Gold writer và batch đọc qua manifest |
| Article state hiện hành, membership, event, review | MongoDB Gold | Gold writer commit lệnh stream/batch. Serving API và projection reader đọc |
| Query projection và checkpoint analytics | DuckDB | Analytics service single writer. Dashboard và API đọc snapshot đã commit |

Một Gold document phải truy ngược đến Silver branch, manifest generation, article_key, input fingerprint, processing version và Bronze observation. Event đi qua association và phiên bản bài tại revision có hiệu lực. Giữ lịch sử alias/redirect/tombstone theo retention để tái dựng. Dữ liệu MongoDB, tệp Gold xuất HDFS và DuckDB không có đường ghi ngược lẫn nhau. Phase 7.5 kiểm tra lineage và so sánh membership/snapshot/aggregation ở cùng revision.
