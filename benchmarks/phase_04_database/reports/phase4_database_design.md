# Phase 4 · Thiết kế kho sự kiện tai nạn

Gold phải trả lời hai câu hỏi khác nhau. Khi một bài đến, hệ thống cần tìm đúng các vụ có thể liên quan tại thời điểm bài đăng. Khi người đọc mở dashboard, mỗi vụ chỉ xuất hiện một lần và thương vong phải phản ánh bằng chứng từ các bài cùng vụ. Một kho ghi nhanh nhưng bỏ sót ứng viên, nhân đôi số nạn nhân hoặc để lộ liên kết dở dang sẽ sai ở một trong hai bước này.

Tài liệu đối chiếu mã A2 trên nhánh `feat/a2-incremental-medallion` tại `7dcd70a`. [Phase 1](../../phase_01_storage/reports/phase_1_final/report.md) đã kiểm chứng HDFS 3 DataNode, RF2, ORC Snappy. [Phase 2](../../phase_02_batch/reports/phase_2/v2/report.md) chọn Python và Polars. [Phase 3 V2](../../phase_03_streaming/phase3/v2/a2/README.md) đo engine Streaming. Phase 4 bắt đầu từ Silver đã lưu, giữ nguyên journal, checkpoint, ngưỡng ghép, bộ trích xuất và các dịch vụ đang chạy.

## 1. A2 đang lưu gì

[Cấu hình](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/config.py) tách các tệp theo thế hệ tại `data/gold/a2/<run>/`. Tên trong [DDL](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/repository.py) là tên logic. [ProvisionalRepository](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/streaming/repository.py) đổi chúng sang tiền tố `provisional_` trong `provisional.duckdb`. [CanonicalRepository](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/batch/repository.py) dùng `canonical_` trong `canonical.duckdb` và bản làm việc `merged.duckdb`. Riêng `accident_events` trở thành `provisional_events` hoặc `canonical_events`.

| Đối tượng logic | Khóa và vai trò |
|---|---|
| `articles` | Một `article_key` cho một bài hiện hành. Gồm nguồn, URL, tiêu đề, mô tả, giờ đăng, địa điểm, xe, thương vong, cờ, payload trích xuất và fingerprint đầu vào Gold. |
| `accident_events` | `event_id` là khóa chính. `anchor_article_key` duy nhất, cố định mốc tìm kiếm `anchor_published_at`. Lưu khoảng thời gian đăng, tổng hợp, số bài, bằng chứng, lý do cần xem xét và phiên bản tổng hợp. |
| `event_articles` | Khóa chính `article_key` giới hạn một liên kết hiện hành cho mỗi bài. Có `event_id`, kết luận `new_event` hoặc `matched`, điểm, chi tiết và dấu vân tay cấu hình, mô hình. |
| `match_reviews` | `review_id` là hash từ khóa bài, fingerprint, lý do và phiên bản ghép. Lưu tham chiếu nguồn, payload, giải thích và trạng thái `pending` hoặc `resolved`. |
| `article_updates` | Mỗi khóa bài có tối đa một bản mốc thay đổi theo trường. `read_articles` lấy thêm các mốc này khi khôi phục bằng chứng. |
| `article_revisions` | Mỗi lần sửa qua `update_article` có mã riêng, khóa bài, fingerprint cũ, payload cũ và fingerprint thay thế. |
| `event_runs` | Nhật ký theo `run_id`, cấu hình, thống kê và mô hình ở các trình chạy như [events/run.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/run.py), [batch/run.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/batch/run.py) và [projection.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/projection.py). |
| `event_schema`, `a2_content` | Phiên bản schema và token thay đổi nội dung. Token của từng tệp được cập nhật cùng giao dịch Gold và dùng để quyết định sao chép, xuất bản. |
| `accident_event_summary`, `article_event_summary` | Hai view lần lượt bổ sung danh sách URL phân biệt và kết quả ghép theo bài. |
| `stream_receipts` | Tạo bởi `ProvisionalRepository.initialize()` cho đường xử lý có biên nhận. `apply_gold` khởi tạo DDL trực tiếp. Không giả định nó ghi biên nhận hay `event_runs` mỗi lượt. |

Tệp `state.duckdb` lưu [journal](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/state.py) gồm `raw_articles`, `kafka_messages`, `processing_state`, `runtime_meta`. Nó chịu trách nhiệm nhận diện phiên bản, phát lại và công việc còn chờ. Phase 4 không thay kho này.

## 2. Từ một bài tới một vụ

1. [windows.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/windows.py) cấp cho [apply_gold](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/gold.py) các hàng Silver trong phạm vi đang xử lý. Chỉ hàng có nhãn `accident` và `is_duplicate=False` mới được đưa vào ghép. Vẫn tra tất cả khóa của đợt để gỡ bài từng hợp lệ nhưng nay bị loại. Streaming dùng `duplicate_status=unchecked`. Batch mới thực hiện L1.
2. [prepare_article](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/adapter.py) chuẩn bị bằng chứng, thời gian UTC và fingerprint từ hàng Silver. Kho đọc fingerprint hiện hành theo khóa. Bản giống nhau được bỏ qua trừ khi phải xét lại. Các bài cần xử lý được sắp theo giờ đăng rồi khóa bài, ghi vào `articles` và lưu tạm trong `Members`.
3. Bài có lý do ngăn ghép đi thẳng tới xem xét. Các bài còn lại tìm ứng viên theo mục 3. [MatchingService](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/service.py) dùng [quy tắc ghép](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/matching.py) với bằng chứng địa điểm, thời gian, phương tiện, tương đồng ngữ nghĩa và từ vựng. Mô hình văn bản dùng đúng tập văn bản thành viên cùng bài đến khi có ứng viên. Không đưa chi phí tính điểm này vào thời gian truy vấn DB.
4. Với `new_event`, kho tạo ID bằng UUIDv5 từ namespace dự án và khóa bài neo, chèn sự kiện rồi chèn liên kết. Với `matched`, kho thêm liên kết tới sự kiện đã có. Với `needs_review`, kho ghi hoặc cập nhật theo `review_id`, không tạo liên kết. Chạy lại cùng payload không tạo thêm một vụ.
5. [refresh_event](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/repository.py) đọc lại toàn bộ thành viên của mỗi vụ bị tác động một lần sau vòng ghép. [aggregate_members](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/aggregation.py) chọn giá trị mới nhất có bằng chứng theo từng trường. Nếu bằng chứng đồng hạng mâu thuẫn, giữ dấu cần kiểm tra. Với quốc gia, bằng chứng trực tiếp ưu tiên hơn suy đoán từ nguồn báo. Danh sách xe lấy hợp, thương vong không cộng giữa các bản tin cùng vụ. Ví dụ hai bài đều ghi 2 người chết thì kết quả không tự tăng thành 4.

## 3. Truy vấn trọng tâm D2

Với giờ đăng UTC `t`, A2 đặt `past_only=True` và hai bán kính bằng nhau. Cửa sổ đóng là `[t − 4 giờ, t]` cho Streaming và `[t − 72 giờ, t]` cho Batch. Lịch Batch mặc định 86.400 giây, độc lập với hai cửa sổ. Khóa thời gian truy vấn là giờ đăng của **bài neo**, không phải giờ tai nạn hoặc thời điểm cập nhật gần nhất.

```sql
SELECT event_id, province, anchor_published_at
FROM accident_events
WHERE province IS NOT DISTINCT FROM ?
  AND anchor_published_at BETWEEN ? AND ?
ORDER BY anchor_published_at, event_id
```

Đây chỉ là bước đầu trong `EventRepository.find_candidates`. Với tỉnh xác định, [retrieve_candidates](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/retrieval.py) kiểm tra lại danh mục. Với tỉnh rỗng, A2 giữ các bản ghi có tỉnh rỗng để xét tiếp. [compatible_location](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/location.py) đòi hỏi giao giữa các khóa địa điểm của bài đến và bài neo. Có thể dùng tỉnh Việt Nam, quốc gia kết hợp vùng hoặc thành phố, hoặc mã định danh kết hợp hiện trường. So khớp hai giá trị NULL đơn thuần chưa đủ.

Từng vụ chỉ cung cấp thành viên có giờ đăng trong chính cửa sổ đó, sắp theo `article_key`. Tập thông tin gồm ID, neo, địa điểm, giờ neo, văn bản, thành viên và phương tiện. Repository còn hỗ trợ nhánh `dated_followup` nếu bán kính phụ dài hơn bán kính chính. A2 đặt chúng bằng nhau nên nhánh mở rộng không phát sinh ở hai cấu hình trên.

Điểm cần đo là số lần chuyển qua lại giữa Python và DB. Mã gốc có thể đọc neo, danh sách khóa, rồi đọc từng bài chưa có trong cache. Đọc theo lô giúp giảm số lượt nhưng có thể chuyển nhiều payload thừa, nhất là nhóm tỉnh rỗng. D2 cần tách truy vấn và truyền dữ liệu, khôi phục đối tượng, chuẩn bị ứng viên. Nếu trình điều khiển giải mã khi gọi `fetchall` thì chi phí đó nằm trong bước truy vấn phía client. Đây không phải thời gian CPU thuần của server.

## 4. Sửa bài, đối soát và giao dịch

**Hai đường sửa khác nhau.** `EventRepository.update_article` giữ trường cũ khi bản mới thiếu thông tin và không có cờ xung đột. Nó cập nhật tại chỗ, ghi `article_revisions` và upsert `article_updates`. Ngược lại, `apply_gold` của A2 tính tập thay thế rồi gỡ các liên kết, review và bài cũ trong cùng giao dịch. Nếu thay neo, hàm lấy payload các thành viên còn lại, xóa sự kiện cũ và ghép lại nhóm. Nếu neo còn, hàm làm mới tổng hợp của vụ sau khi gỡ thành viên. Đường này không tự ghi lịch sử bằng `update_article`. Bản ghi phiên bản thêm bởi fixture D3 phải được nhận diện riêng.

**Bài muộn.** Batch quét theo ngày đối với dữ liệu trước cửa sổ hiện tại. Nó đánh dấu `revisit` cho các bài tai nạn đã xử lý có thể bị ảnh hưởng trong 72 giờ kế tiếp. Trong khung đầu vào, `reconcile=True` còn cho phép xét lại bài không đổi ở cùng tỉnh tính từ mốc sửa sớm nhất. Việc xử lý lại chỉ một bài đơn lẻ không đủ để kiểm chứng toàn bộ cơ chế lập lịch này.

**Biên giao dịch.** `apply_gold` mở một giao dịch cho một lần cập nhật một kho. DDL thông thường có FK. Khi tạo kho A2 mới, mã chủ động bỏ mệnh đề `REFERENCES` để tránh DuckDB kiểm tra tức thì khi thay nhóm. DDL cũng bỏ chỉ mục `event_province_time` trên cột tỉnh có thể thay đổi. PK, UNIQUE và CHECK còn hiệu lực. Trước commit, A2 kiểm tra số bài bằng số liên kết cộng số review đang chờ và không có liên kết mồ côi. Lỗi dẫn tới rollback. Đối chiếu Phase 4 còn cần kiểm tra từng khóa, neo, số thành viên, bằng chứng và trạng thái review vì tổng số đúng vẫn có thể che sai liên kết.

**Serving.** [Runtime](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/runtime.py) ghi provisional rồi áp cùng thay đổi lên `merged.duckdb` trước checkpoint Streaming. Khi ghép lên bản phục vụ, các bài chung từ provisional chỉ là gợi ý. Nếu quyết định ghép không xác nhận đúng một sự kiện chung, A2 có thể chuyển sang `unconfirmed_shared_event`. Sau Batch, [reset_overlay](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/serving.py) thay nền bằng bản canonical nếu token khác rồi áp lại các bài còn `batch_dirty`. Không nối thẳng hai danh sách sự kiện. Dashboard truy cập snapshot bất biến qua con trỏ được thay nguyên tử. Sao chép tệp khi nội dung đổi có chi phí riêng. Silver, ba tệp Gold, checkpoint và xuất bản không nằm trong một giao dịch phân tán. Journal giữ dấu để phục hồi.

## 5. Dữ liệu dùng để thiết kế

[Manifest Phase 4](../phase4/manifest.json) khóa tệp Silver song ngữ của lần công bố `20261201_101702_b5297a0d`. Đây là snapshot đã lưu của dự án. Nó có cấu trúc khác thư mục theo ngày của A2 hiện tại. [prepare.py](../phase4/prepare.py) đối chiếu manifest lưu trữ và SHA-256, sao chép riêng trong `data_artifacts/phase4`, không khởi động Kafka hay xử lý lại nội dung.

| Phạm vi | Quan sát | Cách hiểu |
|---|---:|---|
| [Kiểm kê Bronze Phase 0.1](../../phase_00_data_analysis/reports/phase_0_1/storage.csv) | 2.404.214 dòng | Gồm 931.869 dòng khám phá URL và cả dữ liệu nạp sau ngày công bố. |
| [URL hợp lệ phân biệt](../../phase_00_data_analysis/reports/phase_0_1/volume.csv) | 1.418.382 | [237.985 URL](../../phase_00_data_analysis/reports/phase_0_1/layer_overlap.csv) khớp Silver đã công bố. Không dùng làm mẫu số suy ra tỷ lệ tai nạn của snapshot. |
| Đợt RSS bổ sung trong snapshot | 9.393 bản ghi | 4.893 bài mới duy nhất ở lần bổ sung đó. |
| Silver đã công bố | 238.106 bài | 260 nguồn, còn 236.419 bài sau đánh dấu trùng. |
| Tệp trích xuất đã khóa | 3.321 dòng | 93 dòng tham chiếu có cờ trùng. Còn 3.228 bài đủ điều kiện, 727 tiếng Việt và 2.501 tiếng Anh. |
| Canonical đã công bố | 1.496 vụ | 1.533 bài đã gán, 1.695 chờ duyệt. Khoảng 1,025 bài **đã gán** mỗi vụ. |
| Provisional đã công bố | 1.518 vụ | 1.555 bài đã gán, 1.673 chờ duyệt. Khoảng 1,024 bài **đã gán** mỗi vụ. |

[Kiểm kê các bảng](../../phase_00_data_analysis/reports/phase_0_1/duckdb_inventory.csv) ghi nhận một dòng cập nhật và một phiên bản cũ mỗi kho trong thế hệ này. Phân bố theo tháng UTC, tỉnh và ngôn ngữ có trong manifest. Trong 3.228 bài đủ điều kiện, 2.826 thiếu `province`. Vì vậy phải xét riêng truy vấn tỉnh rỗng và có tỉnh. 100 bài đầu theo `pub_date, article_key` chỉ dành cho smoke. Tỷ lệ ngôn ngữ của 100 bài đầu khác toàn bộ tập. Số sự kiện đã công bố không thay thế số sự kiện do oracle dựng lại. Phân bố số ứng viên phải lấy từ các truy vấn trên trạng thái tương ứng.

## 6. Thiết kế riêng của Phase 4

[Giao diện](../phase4/model.py) nhận các thay đổi logic đã tính từ A2. Ghi một đợt gồm sự kiện, bài và phiên bản trong cùng transaction. Một bài mang quyết định liên kết hoặc review. Phần đối chiếu dùng khóa, nội dung, membership và tổng hợp, loại thời gian kỹ thuật khỏi trạng thái chuẩn. Chi phí ghi thay đổi đã chuẩn bị khác chi phí chạy toàn bộ NLP và truy vấn lại ứng viên. Cần đọc D1, D2 và D3 riêng.

| Kho | Cách tổ chức của benchmark | Đánh đổi và kiểm tra |
|---|---|---|
| [DuckDB](../phase4/sql.py) | Embedded, cursor theo giao dịch, một chủ ghi. Cột khóa, tỉnh, thời gian UTC microsecond và JSON. Nhập theo lô qua Arrow khi đủ lớn. | Đường dữ liệu tương đương về logic cần qua D0. DDL rút gọn khác DDL vận hành. Kiểm tra thay neo, cập nhật cột có chỉ mục, rollback, xung đột khóa. Dung lượng tệp và WAL không tách riêng được chỉ mục bằng phép cộng kích thước tệp. |
| [PostgreSQL](../phase4/sql.py) | PK cho từng thực thể, neo duy nhất, FK hoãn kiểm tra từ bài sang sự kiện, JSONB cho bằng chứng. Pool kết nối, chuẩn bị lệnh lặp, upsert, ghi theo lô và commit đồng bộ. | Chỉ mục theo tỉnh và thời gian neo, theo thời gian riêng, theo sự kiện và giờ đăng bài. Đối chiếu `EXPLAIN (ANALYZE, BUFFERS)` với số hàng thực tế, nhất là nhóm NULL. Đo cả chi phí cập nhật và dung lượng chỉ mục. |
| [MongoDB](../phase4/mongo.py) | Document sự kiện giữ tóm tắt và neo. Bài tham chiếu sự kiện và nhúng quyết định hoặc review. Phiên bản ở collection riêng. Chỉ mục kép theo địa điểm, giờ và thành viên. Ghi `bulk_write` trong transaction trên replica set, snapshot và `majority` với journal. | Tránh dồn toàn bộ bài vào một document tăng không giới hạn. Truy vấn chi tiết cần đọc thêm thành viên. Dùng aggregation cho nhóm theo tỉnh. Replica set một nút chỉ kiểm chứng phục hồi trên một máy. |
| [Cassandra](../phase4/cassandra.cql) | Thiết kế thăm dò theo truy vấn ở mục 7. | Chưa chứng minh được cùng phạm vi nguyên tử và nhất quán. Loại khỏi xếp hạng tương đương. |

## 7. Cassandra ở mức thăm dò

Mỗi `scope` phân tách lượt, kho và thế hệ. Dùng ngày UTC cùng tỉnh làm khóa phân vùng, sắp cụm theo microsecond UTC và ID sự kiện. Tỉnh rỗng có khóa riêng để tránh nhầm với truy vấn mọi tỉnh. Một cửa sổ 4 giờ chạm tối đa hai ngày UTC, cửa sổ 72 giờ chạm tối đa bốn ngày. Đọc từng khoảng, trộn theo mốc neo và ID, lấy thành viên theo ID vụ và thời gian. Phân vùng tỉnh rỗng có thể nóng nên cần đo kích thước thực trước khi cân nhắc chia nhỏ. Bảng theo ngày phục vụ truy vấn không lọc địa điểm.

Dùng khóa xác định cho cùng một thay đổi. So sánh fingerprint kỳ vọng bằng ghi có điều kiện trên bài, giữ cùng `operation_id` khi phát lại, gỡ khóa chỉ mục cũ khi tỉnh, ngày hoặc neo thay đổi. Đề xuất `LOCAL_QUORUM` cho đọc và ghi, `LOCAL_SERIAL` cho thao tác điều kiện trong một trung tâm dữ liệu. Với RF1 chỉ có một bản và không có dự phòng.

Khi thay một neo, bài, thành viên, sự kiện, lịch sử và các mục chỉ mục có thể thuộc nhiều partition. Kiểm tra điều kiện trên khóa bài không ngăn người đọc thấy chỉ mục cũ cùng thành viên mới. Logged batch nhiều partition không cung cấp snapshot cô lập tương đương cho các truy vấn này. Cần thêm cơ chế xuất bản thế hệ đã kiểm chứng, xử lý dọn bản cũ và đo lại chi phí trước khi xem xét D0, D4 và D6. Tệp CQL chỉ mô tả mô hình, chưa triển khai cụm hoặc đo hiệu năng. Chưa có cơ sở chọn database chiến thắng.
