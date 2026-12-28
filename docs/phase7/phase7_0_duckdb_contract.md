# Hợp đồng DuckDB Analytics

> Tài liệu lịch sử. Tầng Analytics hiện đọc MongoDB trực tiếp theo [hợp đồng vận hành mới](runtime_simplification.md).

## Nguồn, mapping và adapter

MongoDB là nguồn Gold có thẩm quyền. DuckDB là bản chiếu đọc, có thể xóa và dựng lại theo revision. Dùng [DuckDB AN2](../../phase6/engines/duckdb.py) cho DDL, Arrow, transaction delete/merge và transaction đọc. Dùng [ChangeSet](../../phase6/synchronization/changes.py) để xác định upsert, delete và các hàng liên đới. Phép diff toàn snapshot hữu ích khi đối soát. Khi chạy thường xuyên, đọc ChangeSet đã commit theo revision, lấy ảnh hàng đúng revision và chỉ chiếu khóa chịu ảnh hưởng.

| Bảng DuckDB | Nguồn | Kiểu và khóa |
|---|---|---|
| events | MongoDB events | event_id VARCHAR PK; TIMESTAMPTZ UTC cho publication; DATE nullable cho ngày xảy ra; số thương vong nullable; mã hành chính/căn cứ và thuộc tính dẫn xuất |
| articles | MongoDB articles | article_key VARCHAR PK; timestamp UTC; nguồn, ngôn ngữ, nội dung tìm kiếm; p_member và p_flag theo link/extraction |
| links | MongoDB links | article_key PK; event_id tham chiếu, quyết định, p_source |
| reviews | MongoDB reviews | article_key PK; trạng thái và lý do |
| catalog | Silver manifest đã cam kết | article_key PK, nguồn, pub_date, accident_label, is_duplicate; p_member và tháng đăng dẫn xuất |
| extracted | Silver manifest đã cam kết | article_key và dữ liệu trích xuất; adapter mẫu không thêm PK, kiểm tra uniqueness đầu vào phép chiếu tương ứng |
| inventory và các aggregate Bronze | Snapshot thống kê Bronze/Silver | provenance, thời điểm, cohort và số lượng theo manifest. Dùng aggregate độc lập khi lệch cohort |
| sync_state | Projector | revision nguồn, operation ID, schema version, thời điểm commit hiển thị |

Ánh xạ theo [queries.projections](../../phase6/engines/queries.py) và manifest/schema Phase 6. Giữ UTC, null và ngữ nghĩa chất lượng từ nguồn. Các ID ổn định xuyên lớp. Trường phân tích từ dữ liệu giả định phải mang căn cứ, ví dụ nguồn suy quốc gia. Quyền API analytics chỉ đọc và nhận revision/watermark của snapshot. API phải giữ tên trường/kỳ lọc từ [thiết kế truy vấn](../phase6_1_query_design.md).

## Đồng bộ và khôi phục

- Initial load ghim MongoDB tại revision R trong snapshot nhất quán, ghép đúng các manifest Silver/Bronze. Xây DB bền vững ở file riêng, đối chiếu schema/PK/FK logic, checksum và AQ0, bắt kịp revision sau R rồi chuyển con trỏ trong cùng service. Giữ phiên cũ cho reader đã ghim. `TemporaryDirectory` trong AN2 chỉ dùng benchmark, cần adapter khác cho lifecycle production.
- Một tiến trình sở hữu file và một writer queue. Mỗi truy vấn có cursor riêng, đọc transaction ghim revision. Hạn chế concurrency, memory/temp spill và thời gian giữ snapshot. API trả watermark của chính snapshot đã đọc. File không được mở read-write từ nhiều tiến trình.
- Pull revision tiếp theo, kiểm schema, checksum và gap. Áp dụng delete trước upsert, gồm trường dẫn xuất phụ thuộc. Ghi sync_state và operation ID cùng transaction DuckDB. Nếu thất bại thì rollback, đọc checkpoint, thử lại. Revision cũ trùng digest là no-op. Trùng revision khác digest hoặc gap không khôi phục được thì dừng và dựng lại. Tombstone của vụ kéo theo link tương ứng trong cùng ChangeSet. Kiểm invariant trước khi publish.
- Theo dõi head MongoDB, revision DuckDB, chênh revision, tuổi commit chưa thấy, thời gian apply, batch size, rebuild, queue và lỗi schema. Trả stale status khi vượt ngưỡng SLO. Chỉ xóa revision nguồn khi tất cả consumer qua mốc giữ và cửa sổ rebuild còn hợp lệ. **OPEN DECISION** thời hạn giữ và freshness SLO.
- Tính nhất quán transaction của file DuckDB áp dụng cho từng revision. MongoDB và DuckDB nhất quán sau khi đồng bộ. Không có transaction chung giữa hai dịch vụ.

## AQ8 và các tình huống kiểm chứng

[Trace AQ8](../../phase6/v2/updates.py) và [test_sync6](../../phase6/tests/test_sync6.py) kiểm diễn biến trạng thái, khóa, projection liên đới, no-op replay và rollback revision thử nghiệm. Kết quả Phase 6 áp dụng cho adapter benchmark. Cần chạy lại với publisher production và lỗi giữa commit MongoDB, sync DuckDB và ACK/đọc API.

| Thay đổi | Phép chiếu và kiểm tra |
|---|---|
| Insert event | Upsert vụ/bài/link cùng revision, kiểm A1 và H3 |
| Add article | Thêm bài/link, tính lại thành viên, nguồn, khoảng đăng |
| Correct event attributes | Thay thuộc tính của cùng ID, kiểm tổng thương vong không đếm lại vụ |
| Correct location | Bỏ đóng góp vùng cũ, cộng vùng mới, giữ căn cứ địa lý |
| Correct occurrence time | Đổi trục ngày xảy ra và lịch lễ, giữ trục ngày đăng khi không đổi |
| Merge events | Tombstone vụ bị gộp, chuyển link, refresh cả vụ sống, không còn link mồ côi |
| Split events | Ghi vụ mới và thành viên theo nhánh, kiểm số vụ và tính duy nhất của mỗi link |
| Remove article | Tombstone bài/link, cập nhật thống kê vụ và chỉ mục tìm |
| Delete event | Tombstone vụ, xử lý toàn bộ link cùng revision |
| Late arrival | Áp dụng revision mới, cập nhật kỳ cũ khi timestamp yêu cầu |
| Replay | Cùng revision/digest không ghi hai lần, watermark không lùi |
| Promote canonical article | Đổi bài chuẩn, anchor và trường dẫn xuất, bảo toàn khóa vụ theo quyết định nguồn |

## Danh mục 28 chức năng

Trạng thái và giới hạn lấy từ kết quả Phase 6.0. Query ID trỏ tới output tham chiếu, dùng dispatch của [benchmark Phase 6](../../phase6/engines/queries.py) và các query engine liên quan. Các hình trực quan là đề xuất frontend.

| ID | Input | Required fields | Query | Output | Status | Data-quality limits | Visualization |
|---|---|---|---|---|---|---|---|
| A1 · Số vụ | events | event_id | [AQ1.A1](../../phase6/results/expected_queries/AQ1.A1.json) | events | READY | Chỉ gồm vụ đã ghép trong kho này. | KPI |
| A2 · Tổng số người tử vong | events | event_id, total_fatalities | [AQ1.A2](../../phase6/results/expected_queries/AQ1.A2.json) | above_fence, coverage, invalid, known, maximum, metric, missing, total, upper_fence, zero | PARTIAL | Tổng đã biết có thể thiếu do tin chưa cập nhật. | KPI with coverage |
| A3 · Tổng số người bị thương | events | event_id, total_injuries | [AQ1.A3](../../phase6/results/expected_queries/AQ1.A3.json) | above_fence, coverage, invalid, known, maximum, metric, missing, total, upper_fence, zero | PARTIAL | Tổng đã biết có thể thiếu do tin chưa cập nhật. | KPI with coverage |
| A4 · Phân bố thương vong | events | event_id, total_fatalities, total_injuries | [AQ1.A4](../../phase6/results/expected_queries/AQ1.A4.json) | events, group, share | PARTIAL | Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý. | Stacked bars |
| A5 · So sánh kỳ | events | event_id, total_fatalities, total_injuries, first_published_at | [AQ2.A5](../../phase6/results/expected_queries/AQ2.A5.json) | as_of, current, current_start, delta, delta_pct, grain, incomplete, metric, previous, previous_start | PARTIAL | Hôm nay cố định theo snapshot 2026-12-01T10:17:29.756800+00:00. Không ngoại suy ngoài dữ liệu. | Period comparison |
| B1 · Số vụ theo kỳ | events + Vietnam holiday calendar (B6) | event_id, first_published_at, incident_date | [AQ2.B1](../../phase6/results/expected_queries/AQ2.B1.json) | axis, events, grain, start | PARTIAL | Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng. | Time series |
| B2 · Thương vong theo kỳ | events + Vietnam holiday calendar (B6) | event_id, total_fatalities, total_injuries, first_published_at, incident_date | [AQ2.B2](../../phase6/results/expected_queries/AQ2.B2.json) | axis, coverage_any, events, grain, known_any, start, total_fatalities, total_fatalities_coverage, total_fatalities_known, total_injuries, total_injuries_coverage, total_injuries_known | PARTIAL | Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng. | Time series with coverage |
| B4 · Ngày trong tuần | events + Vietnam holiday calendar (B6) | event_id, incident_date | [AQ2.B4](../../phase6/results/expected_queries/AQ2.B4.json) | active_days, calendar_days, day, events, events_per_day | PARTIAL | Khoảng trống có thể do thiếu tin. | Weekday bars |
| B6 · Lễ và Tết tại Việt Nam | events + Vietnam holiday calendar (B6) | event_id, total_fatalities, total_injuries, incident_date, country, country_method | [AQ2.B6](../../phase6/results/expected_queries/AQ2.B6.json) | active_days, coverage_any, days, end, events, events_per_day, holiday, known_any, period, start, total_fatalities, total_fatalities_coverage, total_fatalities_known, total_fatalities_per_day, total_injuries, total_injuries_coverage, total_injuries_known, total_injuries_per_day | PARTIAL | Chỉ Việt Nam. Ngày thiếu tin không chứng minh vắng tai nạn. Không suy luận nhân quả. | Holiday comparison bars |
| C1 · Số vụ theo quốc gia | events + geography reference | event_id, country, country_method | [AQ3.C1](../../phase6/results/expected_queries/AQ3.C1.json) | country, dateline, events, inferred, iso, publisher, text, unclassified | PARTIAL | Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. | Country bars |
| C2 · Số vụ theo địa phương | events + geography reference | event_id, country, country_method, province, region, city, district, ward | [AQ3.C2](../../phase6/results/expected_queries/AQ3.C2.json) | adm1_code, city, district, events, iso, level, region, ward | PARTIAL | Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Thiếu tên cha có thể làm trùng tên thành phố. | Hierarchical bars |
| C3 · Thương vong theo địa phương | events + geography reference | event_id, country, country_method, province, region, city, district, ward, total_fatalities, total_injuries | [AQ3.C3](../../phase6/results/expected_queries/AQ3.C3.json) | adm1_code, city, deaths, deaths_coverage, deaths_known, district, events, injuries, injuries_coverage, injuries_known, iso, level, region, ward | PARTIAL | Chưa có mẫu số lưu lượng để xếp hạng an toàn. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. | Regional bars |
| C4 · Bản đồ hành chính | events + geography reference | event_id, country, country_method, province, region, city, district, ward | [AQ3.C4](../../phase6/results/expected_queries/AQ3.C4.json) | code, events, iso, level, mapped, unmapped | PARTIAL | Natural Earth và geoBoundaries trong src/config/map_boundaries/manifest.json chỉ có ADM1 cho 10 nước. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. | Choropleth map |
| C5 · Bản đồ thành phố | events + geography reference | event_id, country, city, region, province | [AQ3.C5](../../phase6/results/expected_queries/AQ3.C5.json) | center_lat, center_lon, city, city_id, events, iso | PARTIAL | Tâm tổng hợp không chỉ hiện trường. Tên duy nhất trong từ điển có thể trùng ngoài từ điển. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. | Point map |
| E2 · Nhóm mức độ nghiêm trọng | events | event_id, total_fatalities, total_injuries | [AQ1.E2](../../phase6/results/expected_queries/AQ1.E2.json) | events, group, share | PARTIAL | Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý. | Severity bars |
| E4 · Thương vong mỗi vụ | events | event_id, total_fatalities, total_injuries | [AQ1.E4](../../phase6/results/expected_queries/AQ1.E4.json) | above_fence, amount, coverage, events, invalid, known, maximum, mean, median, metric, missing, p95, total, upper_fence, zero | PARTIAL | Mẫu số hai chỉ số khác nhau. | Histogram |
| F1 · Nguồn đưa tin | catalog / articles / events / links | source, pub_date, accident_label, is_duplicate, article_key, event_id | [AQ5.F1](../../phase6/results/expected_queries/AQ5.F1.json) | accident, accident_rate, articles, events, month, source | READY | Một vụ có thể được nhiều nguồn đưa tin qua nhiều tháng. Không cộng số vụ giữa các nhóm. | Publisher bars |
| F2 · Ngôn ngữ bài và vụ | catalog / articles / events / links | article_key, is_duplicate, language, event_id | [AQ5.F2](../../phase6/results/expected_queries/AQ5.F2.json) | count, language, level, population, share | READY | Độ phủ đầu mục đếm vụ có ngôn ngữ đầy đủ. Nhãn có thể mặc định từ nguồn. | Language bars |
| F3 · Số bài và nguồn trên vụ | catalog / articles / events / links | article_key, event_id, article_count, source, decision | [AQ5.F3](../../phase6/results/expected_queries/AQ5.F3.json) | actual, events, maximum, mean, median, multiple, p95, single, sources | READY | Bản đăng lại còn sót có thể tăng số bài. | Membership histogram |
| F4 · Khoảng đưa tin | catalog / articles / events / links | event_id, article_key, published_at, first_published_at, last_published_at, article_count | [AQ5.F4](../../phase6/results/expected_queries/AQ5.F4.json) | event_id, events, group, hours, hours_bin, maximum, mean, median, over_72h, p95, share_4h, share_72h, valid | READY | Không đo recall của matching. Vụ một bài có khoảng bằng 0. | Publication span histogram |
| G1 · Thiếu trường ở hai cấp | catalog / extracted / reviews / links / events | article_key, source, language(s), event_id, incident_date, location_text/full, province, region, district, ward, city, road, vehicles(_involved), (total_)fatalities/injuries | [AQ4.G1](../../phase6/results/expected_queries/AQ4.G1.json) | dimension, fatalities, fatalities_missing_rate, incident_date, incident_date_missing_rate, injuries, injuries_missing_rate, language, languages, layer, location, location_missing_rate, records, source, vehicles, vehicles_missing_rate | READY | Hai mẫu số riêng. Trường có giá trị vẫn có thể suy luận hoặc sai. | Missing field heatmap |
| G2 · Phân bố nhãn | catalog / extracted / reviews / links / events | source, language, pub_date, is_duplicate, accident_label | [AQ4.G2](../../phase6/results/expected_queries/AQ4.G2.json) | accident, accident_rate, articles, dimension, language, month, not_accident, not_accident_rate, source, uncertain, uncertain_rate | READY | Chưa có nhãn chuẩn độc lập để tính recall. | Stacked label bars |
| G3 · Tỷ lệ ghép vụ | catalog / extracted / reviews / links / events | is_duplicate, accident_label, review_reasons, article_key, event_id, decision, status | [AQ7.G3](../../phase6/results/expected_queries/AQ7.G3.json) | articles, group, population, share, stage | READY | Đây là tỷ lệ gắn khóa, không đo độ đúng của quyết định. | Funnel with denominators |
| H1 · Tìm từ khóa | events / articles / links | article_key, title, description, event_id | [AQ6.H1](../../phase6/results/expected_queries/AQ6.H1.json) | article_page, articles, event_page, events, fold, limit, offset, term | READY | Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. | Results table |
| H2 · Bộ lọc kết hợp | events / articles / links | first_published_at, event_id, country, city, vehicles_involved, total_fatalities, total_injuries, article_count, source, language, article_key | [AQ6.H2](../../phase6/results/expected_queries/AQ6.H2.json) | count, fraction, ids_sha256, page, params | READY | Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. | Filters and table |
| H3 · Chi tiết sự kiện | events / articles / links | events.*, article_key, source, url, title, published_at, decision, extraction_payload | [AQ5.H3](../../phase6/results/expected_queries/AQ5.H3.json) | detail_sha256, event_id, members | READY | Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. | Details and timeline |
| I1 · Đối chiếu các lớp | manifest / aggregate Bronze / catalog / Gold | rows, normalized URL, article_key, is_duplicate, accident_label, event_id, pending_reviews | [AQ7.I1](../../phase6/results/expected_queries/AQ7.I1.json) | count, snapshot, stage | PARTIAL | Không có cùng cohort Bronze để tính tỷ lệ loại từ đầu. | Cohort table |
| I2 · Tải thu thập | manifest / aggregate Bronze / catalog / Gold | domain, normalized URL, captured timestamp, publication timestamp, kind | [AQ7.I2](../../phase6/results/expected_queries/AQ7.I2.json) | count, key, median_hours, metric, p95_hours | PARTIAL | Không suy ra lịch chạy liên tục hay số bài xuất bản từ số dòng thu. Chỉ có mã lượt cho một phần RSS. | Frequency and lag chart |
