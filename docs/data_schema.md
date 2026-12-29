# Lược đồ dữ liệu và cách đếm

## Khóa và thời gian

| Trường | Ý nghĩa |
| --- | --- |
| `article_key` | Định danh bài từ nguồn và URL chuẩn hóa. Một URL có thể được quan sát nhiều lần. |
| `message_id` | Định danh một dòng của một manifest Bronze cụ thể |
| `operation_id` | Khóa duy nhất của thao tác cập nhật Gold, giúp phát hiện lần thực hiện lại |
| `event_id` | Khóa vụ tai nạn, có thể có nhiều bài thành viên |
| `published_at` | Thời điểm đăng bài, dùng cho phân vùng và cửa sổ xử lý theo UTC |
| `incident_date`, `time_occurred` | Ngày và thời điểm xảy ra vụ nếu trích xuất được |
| `first_published_at`, `last_published_at` | Hai mốc đăng tin đầu và cuối của vụ |

Ngày xảy ra, ngày đăng và ngày hệ thống thu nhận có thể khác nhau. Khi báo cáo theo ngày, ghi rõ mốc dùng để nhóm dữ liệu.

## Bronze và Silver trên HDFS

Các đường dẫn dưới đây tính từ `PHASE7_HDFS_ROOT`. Mỗi shard có tệp `.orc` và tệp `.manifest.json` cùng tên gốc. Manifest phiên bản 2 chứa `schema_version`, `layer`, `observation`, `path`, `rows`, `sha256` và `format` bằng `orc+snappy`. Bộ đọc kiểm tra đường dẫn, checksum nội dung tệp và số dòng. Xem [định dạng ORC](../src/news_platform/storage/orc_v2.py) và [bộ đọc ghi](../src/news_platform/storage/medallion.py).

| Đường dẫn | Nội dung |
| --- | --- |
| `bronze/YYYY-MM-DD/` hoặc `bronze/unknown-date/` | Bản ghi bài thu được ở từng lượt crawl |
| `silver/stream/YYYY-MM-DD/HH/` | Kết quả xử lý trực tuyến theo giờ |
| `silver/batch/YYYY-MM-DD/` | Kết quả đối soát theo ngày |

Tin trên RabbitMQ mang `message_id`, `article_key`, `article`, `bronze_sha256` và `bronze_reference` dạng `đường_dẫn_manifest#vị_trí_dòng`. Có thể lần ngược từ Gold qua `silver_manifest`, `silver_ordinal`, `feature_manifest` và `bronze_reference` nếu bản ghi có các tham chiếu này.

## Gold trên MongoDB

Bảng sau liệt kê các trường chính theo [mã lưu trữ](../src/news_platform/database/gold.py) và [trường công bố qua Serving](../src/news_platform/serving/api.py). Các trường nghiệp vụ có thể thiếu khi nguồn tin chưa đủ chi tiết.

| Collection | Khóa hoặc liên kết | Nội dung tiêu biểu |
| --- | --- | --- |
| `catalog` | `_id = article_key` | `source`, `language`, `title`, `published_at`, `normalized_url`, `accident_label`, `duplicate_status`, `duplicate_of_article_key`, `late_arrival` |
| `extracted` | `_id = article_key` | Thông tin trích xuất và dấu vết đặc trưng phục vụ đối soát |
| `articles` | `_id = article_key` | `url`, `country`, `province`, `road`, `incident_date`, `vehicles`, `fatalities`, `injuries` |
| `links` | `_id = article_key` → `event_id` | `decision`, `match_score`, `match_version`, `assigned_at` |
| `reviews` | `_id = article_key` | `review_id`, `status`, `reasons`, `created_at` |
| `events` | `_id = event_id` | `anchor_article_key`, `country_method`, `province`, `article_count`, `total_fatalities`, `total_injuries`, `languages` và các mốc thời gian |
| `head` | `_id = gold` | `revision` hiện hành |
| `revisions`, `revision_chunks` | Revision và các phần của thay đổi lớn | `operation_id`, `source`, `committed_at`, thay đổi đối tượng và thành viên |
| `batch_schedule` | `_id = daily` | `next`, `hashes`, `pending_days` |
| `relay_receipts`, `quarantine_receipts` | Định danh lượt phát hoặc tin lỗi | Dấu vết chuyển tiếp và cách ly |

## Quy tắc đọc số liệu

- Đếm số vụ trên `events`. Đếm số bài đã ghép trên `links`. Tách hàng chờ ghép vụ ở `reviews` khỏi nhóm cần xem xét ở bước phân loại.
- Cộng thương vong một lần trên mỗi vụ. Báo cáo số vụ có dữ liệu kèm tổng. Giá trị thiếu biểu thị chưa rõ, còn 0 biểu thị đã ghi nhận bằng không.
- Với `country_method = publisher_default`, quốc gia được suy từ nguồn báo. Khi phân tích địa lý, tách nhóm suy đoán nếu cần bằng chứng địa điểm rõ ràng.
- Trong dữ liệu mô phỏng, `canonical_sim_events`, `canonical_sim_articles`, `canonical_sim_links` và `canonical_sim_reviews` chứa phần giả lập. Góc nhìn `merged_*` kết hợp phần này với Gold thật. `head` có thêm mốc `merged`. Các chỉ số nguồn, lọc và trích xuất từ `catalog` và `extracted` vẫn phản ánh đầu vào thật. Tránh chia số vụ Merged cho số bài thật để tính tỷ lệ ghép.
