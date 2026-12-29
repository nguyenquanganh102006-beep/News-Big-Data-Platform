# Phase 0.1 — Dữ liệu thực tế và yêu cầu hệ thống A2

**Ngày đo 27/12/2026 • Giờ Việt Nam (UTC+7) • News Big Data Platform**

## 1. Tổng quan dữ liệu

**Ngày 26/12 xác minh được ít nhất 17.607 URL có ngày đăng từ 212 tên miền.** Đây là số quan sát trực tiếp trên website. Kho Bronze tại thời điểm kiểm kê có 1.418.382 URL hợp lệ duy nhất qua nhiều đợt thu thập. Bản Gold chính thức được khảo sát có 1.496 vụ, thuộc một lần xử lý cũ trên tập nhỏ hơn. Ba con số trả lời ba câu hỏi khác nhau.

### 1.1. Kiểm kê trực tiếp nhà xuất bản

Đã kiểm tra 347 tên miền trong cấu hình (72 thuộc danh sách Việt, 275 thuộc danh sách Anh sau chuẩn hóa). Bao gồm nguồn chưa xác minh, tên thay thế và nguồn ngoại ngữ. Trong 247 tên miền quan sát được ngày đăng năm 2026, xác nhận 92.411 URL, gồm 79.717 từ sitemap tin tức, 7.014 từ RSS và 5.680 từ API bài viết. Có 66.860 URL trùng với kho đã lưu, 65.853 trùng cả ngày đăng. **Chưa xác minh được tổng cả năm của bất kỳ website nào.** 88 miền chưa tìm được ngày đăng hợp lệ, 12 miền chưa đọc được robots.txt nên dừng kiểm tra sâu.

| Ngày đăng | Miền có bằng chứng | URL trực tiếp | Trong Bronze | Trùng cả ngày đăng |
|---|---:|---:|---:|---:|
| 24/12 | 109 | 3.169 | 2.245 | 1.954 |
| 25/12 | 193 | 8.552 | 6.649 | 6.429 |
| 26/12 | 212 | 17.607 | 12.475 | 12.330 |
| 27/12, ngày đang diễn ra | 208 | 22.746 | 7.264 | 7.056 |

![Ngày đăng trực tiếp và mức giao với kho](phase_0_1/sites.png)

Ngày 26/12 riêng sports.yahoo.com có 3.946 URL và vietnam.vn có 1.788. Hai miền chiếm 32,6% số quan sát. Cần mô phỏng nguồn lớn dồn tin khi thử tải. Chênh lệch 5.132 URL so với Bronze cần kiểm tra thêm theo danh sách nguồn đang bật và thời điểm lấy tin. Chưa có cơ sở xem đây là tỷ lệ mất bài. Trong 158 nguồn cấu hình active hoặc verified_english, quan sát được 11.727 URL từ 124 miền ngày đó. Nhãn nhóm nguồn không bảo đảm ngôn ngữ từng bài.

**Cách đo.** Từ 11:26 đến 11:39, ghi 4.718 mục kiểm tra gồm cả đường dẫn bị từ chối. Đọc robots.txt (ví dụ [VnExpress](https://vnexpress.net/robots.txt), [Tuổi Trẻ](https://tuoitre.vn/robots.txt)), tối đa 15 đường dẫn chính/miền sau robots, bổ sung trang chủ, RSS tự khai báo và [bài đăng WordPress](https://developer.wordpress.org/rest-api/reference/posts/) khi nhận diện được. Chỉ lấy URL cùng miền có publication_date, published hoặc date_gmt, bỏ lastmod. Chuẩn hóa URL, giữ ngày đầu gặp trong mỗi lượt và ưu tiên lượt bổ sung nếu khác. Với WordPress, lấy khoảng đệm 23–28/12, tối đa 8 [trang 100 bài](https://developer.wordpress.org/rest-api/using-the-rest-api/pagination/). 55/56 miền trả danh sách có trang cuối ngắn. Điều này chỉ phản ánh endpoint posts. Dữ liệu có thể gồm bản dịch, tin đăng lại hoặc ngày sai do nhà xuất bản. Ngày 27 chưa khép lại và có thể có bài hẹn giờ.

RSS và sitemap thay đổi theo thời gian. Tháng 1 chỉ có 9 miền truy được ngày đăng, tháng 12 có 245. Không nội suy tăng trưởng từ độ phủ này. Để đo đủ hơn, cần thu định kỳ trước khi tin rời feed, đối chiếu kho lưu trữ phân trang của từng báo và theo dõi ngày thiếu. Ô trống là chưa xác minh.

- Xem [từng miền](phase_0_1/website_status.csv), [135 miền thiếu bằng chứng ngày 26](phase_0_1/website_unverified.csv), [nhóm nguồn](phase_0_1/website_by_registry.csv), [nhật ký kiểm tra](phase_0_1/website_evidence.csv), [WordPress](phase_0_1/wp_posts.csv).
- Tra theo [miền và ngày](phase_0_1/website_domain_day.csv), [ngày](phase_0_1/website_daily.csv), [tuần](phase_0_1/website_weekly.csv), [tháng](phase_0_1/website_monthly.csv), [phương thức](phase_0_1/website_method.csv).

### 1.2. Kho đã lưu lúc 11:24:55

Đọc metadata theo tệp và tổng hợp theo nhóm [schema](phase_0_1/schemas.csv). Cố định danh sách tệp trước khi đo để crawler tiếp tục chạy. Đối chiếu theo URL giữa các lớp, tách các phiên bản vật lý khỏi kết quả nghiệp vụ.

| Đơn vị | Số lượng | Ý nghĩa |
|---|---:|---|
| Dòng Bronze Parquet | 2.404.214 | Gồm 931.869 dòng chỉ khám phá URL |
| Dòng có dạng bài báo | 1.472.345 | Bao gồm các lần lấy lặp |
| Dòng hợp lệ | 1.471.171 | Loại 4 URL lỗi và 1.170 tiêu đề trống |
| URL duy nhất | 1.418.382 | 312 miền, 454.215 bài Việt và 964.167 bài Anh theo nguồn |
| Khóa nguồn + URL | 1.433.313 | Phân biệt khi ước tính công việc Producer |
| URL giao với Silver đã công bố | 237.985 | 121 mục Silver không khớp và 1.180.397 URL Bronze ngoài bản đó |

Xem [quy mô](phase_0_1/volume.csv), [loại nguồn dữ liệu](phase_0_1/bronze_kind.csv), [giao giữa các lớp](phase_0_1/layer_overlap.csv) và [độ phủ theo tháng](phase_0_1/silver_coverage_by_month.csv). Chênh lệch giữa hai tập không trực tiếp cho biết hàng đợi hiện tại của A2.

## 2. Hồ sơ dữ liệu và rủi ro chất lượng

Dùng hàm chuẩn hóa URL của dự án, loại tham số theo dõi và fragment. Mỗi URL ưu tiên bản có ngày đăng, rồi lần thu gần nhất, độ dài thân bài và đường dẫn tệp để phá hòa. Đếm riêng biệt trên dấu băm SHA-256 của URL và văn bản đã bỏ khoảng trắng hai đầu. Có 52.789 dòng dư (3,59% dòng hợp lệ), 33.465 URL lặp, 4.040 URL thay đổi tiêu đề và 386 URL có ngày đăng mâu thuẫn. Vì thế cần kiểm tra cập nhật cùng khóa trong bài thử replay.

| Trường phân tích | Kiểu | Thiếu | Giá trị khác nhau | Vai trò và điểm cần chú ý |
|---|---|---:|---:|---|
| URL chuẩn | Chuỗi | 0 | 1.418.382 | Định danh, chống ghi lặp sau khi kiểm tra đầu vào |
| Tiêu đề | Chuỗi | 0 | 1.176.543 | Lọc và so khớp, trùng tiêu đề chưa đủ kết luận sao chép |
| Mô tả | Chuỗi | 41,46% | 770.132 | Văn bản thay thế khi thiếu thân bài |
| Thân bài | Chuỗi | 48,73% | 686.486 | Trích xuất địa điểm, thương vong |
| Ngày đăng | Timestamp | 0,098% | 999.033 | Đặt cửa sổ ghép, cần kiểm tra múi giờ |
| Lúc thu | Timestamp | 0 | 1.014.804 | Đo tải ghi, có các đợt cùng thời điểm |
| Miền / nguồn | Chuỗi | 0 | 312 mỗi trường | Theo dõi tải lệch |
| Ngôn ngữ | Chuỗi | 0 | 2 | Phân tầng kiểm thử |
| Quốc gia nhà xuất bản | Chuỗi | 2,64% | 20 | 37.442 URL chưa ánh xạ, không thay cho vị trí vụ việc |

| Ký tự khi có dữ liệu | Trung bình | Trung vị | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|
| Tiêu đề | 73,6 | 72 | 112 | 137 | 649 |
| Mô tả | 168,8 | 149 | 342 | 559 | 24.851 |
| Thân bài | 3.842 | 3.007 | 9.289 | 14.483 | 1.451.286 |

727.197 bài có thân bài, 704.303 bài (49,66%) dài ít nhất 300 ký tự. Đây là chỉ báo độ dài, chưa xác minh nội dung đầy đủ. Phải thử cả tin ngắn và bài rất dài để kiểm tra bộ nhớ. 1.393 URL thiếu ngày, không ghi nhận lỗi parse riêng trên ngày có giá trị, 23.248 dấu thời gian thiếu múi giờ được quy ước giờ Việt Nam và 151 ngày đăng sau lúc lấy. Dữ liệu có ngày trải từ 01/09/1997 đến 27/12/2026. Tách các bất thường khỏi ước lượng độ trễ.

Chi tiết [trường](phase_0_1/bronze_profile.csv), [độ dài](phase_0_1/lengths.csv), [URL lặp](phase_0_1/bronze_conflicts.csv), [quốc gia](phase_0_1/by_country.csv), [ngôn ngữ](phase_0_1/by_lang.csv). Các trường nghiệp vụ ở mục 6.

## 3. Tăng trưởng quan sát được

![Bài đã lưu theo tháng đăng](phase_0_1/months.png)

Trong 1.416.989 URL có ngày, 1.413.533 thuộc 2026. Tháng 9 có 161.864 URL, tháng 10 giảm 20,70% còn 128.362, tháng 11 tăng 105,85% lên 264.233 khi số miền tăng từ 203 lên 300. Tháng 12 mới có 27 ngày, gồm cả ngày đo dở. Vì độ phủ thay đổi, dự báo dung lượng cần nhiều kịch bản. Kho tăng thực theo thời điểm [lần đầu thấy URL](phase_0_1/first_seen.csv) và [ngày thu thập](phase_0_1/capture_day.csv), nổi bật là đợt nạp 868.193 dòng trong khoảng 19 giờ 54 phút kể cả lúc nghỉ.

Tra kho theo ngày đăng [giờ](phase_0_1/published_hour.csv), [ngày](phase_0_1/published_day.csv), [tuần](phase_0_1/published_week.csv), [tháng](phase_0_1/published_month.csv), [tăng trưởng](phase_0_1/published_distribution.csv), [miền và ngày](phase_0_1/domain_by_day.csv). Mỗi miền có từ 1 đến 65.948 URL, trung bình 4.546, trung vị 883, P95 15.068, P99 32.485. [Phân bố nguồn](phase_0_1/by_domain.csv) cho thấy chia đều số miền cho mỗi worker có thể gây lệch tải.

## 4. Khối lượng xử lý

### 4.1. Theo thời điểm đăng của bài đã lưu

Các khoảng cố định tính cả ô trống giữa hai đầu chuỗi, có thể có khoảng đầu/cuối chưa đủ. Hai hàng trượt lấy mẫu mỗi 15 phút khi đủ độ dài. 15 phút chỉ còn là mốc phân tích. **Batch chạy theo chu kỳ 24 giờ, đối soát trong cửa sổ 72 giờ.**

| Khoảng | Min | TB | Trung vị | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| 5 phút | 0 | 13,6 | 10 | 35 | 80 | 1.469 |
| 15 phút | 0 | 40,8 | 30 | 98 | 221 | 1.675 |
| 1 giờ | 0 | 163,4 | 126 | 365,45 | 941,88 | 3.638 |
| 4 giờ | 23 | 653,5 | 494 | 1.434,6 | 3.638,68 | 12.336 |
| 24 giờ | 1.160 | 3.915,6 | 3.015 | 7.676 | 20.867,2 | 44.502 |
| 72 giờ | 4.140 | 11.682,1 | 8.666 | 22.289 | 66.086,6 | 84.559 |
| 4 giờ trượt | 5 | 653,2 | 500 | 1.437,55 | 3.749,11 | 12.757 |
| 72 giờ trượt | 4.000 | 11.529,5 | 9.176,5 | 22.235 | 60.316,98 | 86.384 |

Đây là tổng trước lọc, dùng để chọn quy mô ngữ cảnh. 80 [cụm cùng miền, cùng giây](phase_0_1/timestamp_clusters.csv) từ 50 URL trở lên chứa 9.994 URL. Riêng renfrewshire24.co.uk có 1.426 URL cùng giây ngày 29/11. [Nếu tạm bỏ cụm](phase_0_1/timing_sensitivity.csv), đỉnh 5 phút giảm từ 1.469 xuống 467. Cần kiểm tra tải dồn và sai timestamp riêng. Xem [khoảng cố định](phase_0_1/windows.csv), [4 giờ](phase_0_1/rolling4.csv), [72 giờ](phase_0_1/rolling72.csv).

### 4.2. Theo thời điểm thu thực tế

![Tải thu thập](phase_0_1/load.png)

| Khoảng có dữ liệu | Min | TB | Trung vị | P95 | P99 | Max |
|---|---:|---:|---:|---:|---:|---:|
| RSS thô / 5 phút | 100 | 2.368,94 | 410 | 8.279,4 | 9.170,28 | 9.393 |
| RSS mới hoặc đổi ước tính / 5 phút | 0 | 1.162,06 | 295 | 4.406,8 | 4.988,56 | 5.134 |
| Nạp lịch sử mới / 5 phút | 149 | 3.982,54 | 3.507 | 9.506,25 | 12.950,67 | 14.827 |
| Mọi kiểu thu / 5 phút | 42 | 4.011,84 | 3.267 | 10.301 | 22.700,14 | 98.807 |

RSS có 19.624 dòng Việt và 20.648 dòng Anh. Dùng system_created_at hoặc trường crawled_at/collected_at tùy nguồn. Có 17 khoảng hoạt động và 689 tệp, chỉ truy được mã lượt rõ cho [4 đợt tiếng Anh](phase_0_1/crawl_turns.csv). Một khoảng có thể cắt qua lượt thu. Trung bình khi hoạt động là 7,90 dòng RSS/s, đỉnh bình quân 31,31/s. Lịch sử tương ứng 13,28 và 49,42/s. Chưa đo được đỉnh từng giây tại broker.

So sánh theo nguồn và URL với lần trước bằng tiêu đề, mô tả, thân bài và ngày đăng cho 19.190 lần đầu và 565 thay đổi. Đỉnh 5.134 gồm cả khởi tạo, tương đương 17,11 bản ghi/s nếu trải đều. Cần đo lag khi dồn cả lượt một lần. [Biến động RSS](phase_0_1/rss_delta.csv) và [chi tiết tệp](phase_0_1/crawl_files.csv) chưa chứng minh lịch thu chạy liên tục. [Độ trễ đăng đến thu](phase_0_1/capture_lag.csv) trung vị RSS Việt 94,45 giờ, Anh 26,45 giờ, gồm cả tin cũ trong feed nên không dùng làm SLA xử lý.

## 5. Dung lượng lưu trữ và dự báo

### 5.1. Dung lượng đã ghi nhận

Tại thời điểm kiểm kê ngày 27/12/2026, các nhóm tệp đã đo chiếm khoảng **17,29 GB** sau khi loại phần đếm trùng qua hard link. Báo cáo dùng GB thập phân (1 GB = 10⁹ byte) và cộng kích thước tệp, chưa đo số khối đĩa thực cấp phát, dung lượng Kafka hay tệp tạm khi chạy.

| Nhóm | Số tệp | GB | Cách đọc |
|---|---:|---:|---|
| Bronze Parquet | 46.081 | 1,550 | 2.404.214 dòng, trong đó 931.869 dòng khám phá URL |
| Silver Parquet | 2.753 | 2,257 | 5.517.641 dòng qua nhiều phiên bản và bước xử lý |
| Gold | 24 | 8,367 | Gồm các kho tạm, kho đối soát, trạng thái và kết quả cũ |
| Dashboard | 154 | 4,243 | Phần tăng thêm của 28 phiên bản sau khi trừ hard link |
| Thư mục pipeline lịch sử | 20.884 | 0,846 | Đã bao gồm nhật ký DuckDB dung lượng 0,822 GB |

Bảng liệt kê các nhóm chính. Tổng còn tính các tệp phụ và checkpoint. Nếu cộng trực tiếp mọi đường dẫn dashboard sẽ thu được 9,919 GB. Trong đó 9 đường dẫn cùng trỏ đến các tệp Gold, chiếm 5,676 GB đã tính ở Gold. Xem [kiểm kê tệp](phase_0_1/storage.csv) và [đối chiếu hard link](phase_0_1/hardlinks.csv).

**Phạm vi dữ liệu khác nhau giữa các tầng.** Sau khi bỏ dòng khám phá URL, Bronze có 1.472.345 dòng và 1.418.382 URL chuẩn hóa duy nhất có tiêu đề hợp lệ. Bản công bố cũ `bilingual_20261201_101702_b5297a0d` chỉ có 238.106 bài trong danh mục Silver và 3.321 dòng trích xuất. Gold đối soát của bản này có 3.228 bài đầu vào ghép sự kiện và 1.496 sự kiện. Không thể dùng chênh lệch giữa 1.418.382 và 238.106 để tính số bài bị bộ lọc loại.

Hai tệp trạng thái A2 hiện có tổng cộng 0,500 GB. Tại thời điểm đo chưa có đủ phân vùng Silver của cả streaming và batch cùng kho Gold hợp nhất của A2 hiện hành trên toàn bộ dữ liệu. Vì vậy phần dưới dùng bản công bố cũ để ước lượng chi phí từng lớp. Xem [kiểm kê bảng DuckDB](phase_0_1/duckdb_inventory.csv).

### 5.2. Cần dự trù thêm bao nhiêu dung lượng?

Bảng dưới tính **GB tăng thêm, đã cộng dự phòng 25%**. Mỗi kịch bản lấy tốc độ trung bình nhân với số ngày rồi làm tròn số URL.

| Kịch bản | URL/ngày | 30 ngày | 182 ngày | 365 ngày | 1.095 ngày |
|---|---:|---:|---:|---:|---:|
| RSS quan sát được | 640 | 0,275 | 1,666 | 3,342 | 10,026 |
| Ước lượng theo ngày đăng | 3.906 | 1,661 | 10,075 | 20,205 | 60,615 |
| Lặp lại mức trực tiếp ngày 26/12 | 17.607 | 7,486 | 45,416 | 91,082 | 273,247 |
| Giả lập duy trì tốc độ nạp lịch sử | 1.046.600 | 460,118 | 2.791,380 | 5.598,098 | 16.794,295 |

- RSS ghi nhận 19.190 URL trong 30 ngày, chỉ 8 ngày có dữ liệu. Kịch bản này có thể đánh giá thấp nhu cầu khi crawl liên tục.
- Kịch bản ngày đăng dùng 1.406.092 URL đã thu thập có ngày đăng từ 01/01 đến 26/12/2026 chia cho 360 ngày. Con số này phụ thuộc độ phủ kho hiện có, chưa xác minh tổng số bài xuất bản trên toàn bộ website.
- Tốc độ nạp lịch sử được quy đổi từ 868.193 dòng trong khoảng 19 giờ 54 phút. Chỉ dùng kịch bản này để xem tác động nếu duy trì tải cao. Một dòng nạp chưa chắc tương ứng một URL mới.

**Cách tính.** Mỗi URL mới cần khoảng 1.070–1.456 byte Bronze tùy nguồn, hai bản Silver mỗi bản 355 byte, nhật ký 1.792 byte và Gold tạm 6.626 byte. Mô hình tính thêm 285 byte cho mỗi bản Gold đối soát, Gold hợp nhất và từng bản trong hai bản công bố giả định giữ lại. Hệ số Gold tạm tính trên toàn bộ 238.106 bài, bao gồm chi phí ghi nhận bài đã xử lý. Số bản lưu là giả định dự báo. Nếu giữ thêm bản sao độc lập sau mỗi lần công bố, dung lượng có thể tăng nhanh hơn.

**Đề xuất ban đầu.** Với kịch bản ngày đăng, sau một năm cần thêm khoảng 20,21 GB, đưa tổng phần đã kiểm kê và tăng trưởng dự kiến lên khoảng **37,50 GB**. Riêng Gold tạm chiếm 9,45 trong 16,16 GB tăng thêm trước dự phòng. Nên đo lại lớp này sau khi A2 xử lý đủ dữ liệu và tính riêng Kafka, tệp tạm, bản sao lưu cùng chi phí xử lý phần lịch sử còn tồn trước khi chốt dung lượng đĩa. [Bảng dự báo chi tiết từng lớp](phase_0_1/forecast.csv).

![Dung lượng dự báo](phase_0_1/space.png)

Nếu thu đủ 17.607 URL mới mỗi ngày như mức trực tiếp ngày 26/12 và giữ cơ cấu kích thước của kho, cần thêm khoảng **91,08 GB/năm** đã dự phòng. Đây là phép thử độ nhạy theo một ngày, chưa phải trung bình năm. Chênh lệch so với 20,21 GB cho thấy cần đo lại khi mở rộng nguồn.

Bronze có kích thước tệp trung vị 28.932 byte, P95 71.885 byte. Cần đo chi phí liệt kê và mở tệp riêng với tốc độ đọc tuần tự. Checkpoint A2 chiếm 243.529 byte trong 18 tệp. Không tìm thấy tệp Silver Stream, Silver Batch hoặc Gold merged ở các đường dẫn A2 tương ứng trong lần chốt này. Số 0 ở kiểm kê có nghĩa là thiếu mẫu cho lớp đó.

## 6. Từ bài báo Silver đến vụ tai nạn Gold

Số liệu dưới đây lấy từ bản công bố song ngữ ngày 01/12/2026. Đây là kết quả hệ thống đã xử lý ở thời điểm đó. Không thể suy rộng tỷ lệ này cho toàn bộ Bronze mới, dùng làm nhãn chuẩn để đánh giá độ chính xác hay xem đây là kết quả chạy lại A2.

### Silver giữ những bài nào?

Trong 238.106 bài, hệ thống loại 1.687 bản trùng nội dung (0,71%) và giữ 236.419 bài, kể cả 203 bài mới ở mức nghi trùng. [Phân bố nhãn theo ngôn ngữ và trạng thái trùng](phase_0_1/silver_labels.csv) cho thấy khâu cần ưu tiên kiểm tra là phân loại tin tiếng Anh.

| Ngôn ngữ | Tai nạn | Chưa chắc chắn | Ngoài phạm vi | Tổng sau khử trùng |
|---|---:|---:|---:|---:|
| Tiếng Việt | 727 | 206 | 55.123 | 56.056 |
| Tiếng Anh | 2.501 | 155.028 | 22.834 | 180.363 |
| Tổng | 3.228 | 155.234 | 77.957 | 236.419 |

Chỉ 1,37% số bài giữ lại được gắn nhãn tai nạn. Có 85,95% bài tiếng Anh chưa phân loại dứt khoát, so với 0,37% ở tiếng Việt. Cần lấy mẫu theo nguồn và độ dài văn bản trong nhóm này để đo tỷ lệ bỏ sót. [Hồ sơ Silver](phase_0_1/silver_profile.csv) ghi nhận 212.455 bài thiếu nội dung. Chưa đủ bằng chứng để quy toàn bộ chênh lệch cho việc thiếu thân bài.

Trong 3.228 bài tai nạn, [1.652 bài có thân bài dài ít nhất 300 ký tự](phase_0_1/silver_quality.csv). [Kiểm kê trường trích xuất](phase_0_1/silver_accident_fields.csv) cho thấy 2.919 bài thiếu ngày xảy ra, 2.386 thiếu vùng, 2.227 thiếu thành phố, 806 thiếu phương tiện và 118 thiếu quốc gia. Trong số bài có quốc gia, [1.698 bài dùng mặc định của nhà xuất bản](phase_0_1/silver_dimensions.csv). Khi kiểm tra ghép vụ, cần phân biệt quốc gia suy đoán với địa danh nêu trong bài.

### Vì sao 3.228 bài chỉ tạo thành 1.496 vụ?

| Chỉ tiêu | [Gold tạm thời](phase_0_1/provisional_totals.csv) | [Gold chính thức](phase_0_1/canonical_totals.csv) |
|---|---:|---:|
| Bài đầu vào | 3.228 | 3.228 |
| Bài đã gắn vào vụ | 1.555 | 1.533 |
| Bài chờ xem xét ghép vụ | 1.673 | 1.695 |
| Vụ riêng biệt | 1.518 | 1.496 |
| Quốc gia | 10 | 10 |
| Vụ có số tử vong / tổng người tử vong ghi nhận | 541 / 781 | 531 / 767 |
| Vụ có số bị thương / tổng người bị thương ghi nhận | 359 / 872 | 353 / 850 |

**Nguyên nhân chính là 1.695 bài chưa được gắn vào vụ (52,51%).** Trong 1.533 bài đã gắn, chỉ có 37 bài bổ sung cho các vụ đã có tin. [Phân bố theo vụ](phase_0_1/canonical_dimensions.csv) ghi nhận 1.467 vụ có một bài và 29 vụ có nhiều bài. Hàng chờ ghép vụ này độc lập với 155.234 bài chưa chắc chắn ở khâu phân loại Silver.

[Đối chiếu hai kho](phase_0_1/gold_overlap.csv) cho thấy 1.533 bài có cùng kết quả gắn vụ, 1.673 bài cùng chưa gắn và 22 bài chỉ được gắn ở kho tạm. Cần kiểm tra 22 bài này trước khi kết luận cách ghép nào tốt hơn. Không cộng số vụ của hai kho.

Chỉ 531/1.496 vụ chính thức có số tử vong và 353/1.496 vụ có số bị thương. Giữ giá trị thiếu riêng với số 0. [Ba giá trị tử vong bất thường ở Silver](phase_0_1/casualty_outliers.csv) là 24.118, 2.026 và 121. Cần đối chiếu nguyên văn trước khi sử dụng, nhất là trường hợp có thể nhầm năm hoặc số liệu thống kê với thương vong của một vụ.

### Cửa sổ ghép 4 giờ và 72 giờ có phù hợp?

Đo khoảng cách giữa thời điểm đăng tin trong các vụ đã ghép. [Gold chính thức](phase_0_1/canonical_spans.csv) và [Gold tạm thời](phase_0_1/provisional_spans.csv) có cùng phân bố trên mẫu này.

| Khoảng cách | Trung vị | Phân vị 95 | Trong 4 giờ | Trong 72 giờ |
|---|---:|---:|---:|---:|
| Tin đầu đến tin cuối mỗi vụ có nhiều bài | 1,09 giờ | 19,08 giờ | 22/29 | 28/29 |
| Từng tin bổ sung so với tin đầu | 0,93 giờ | 14,95 giờ | 29/37 | 36/37 |
| Hai tin liên tiếp cùng vụ | 0,85 giờ | 14,86 giờ | 30/37 | 36/37 |

Giữ cửa sổ 4 giờ cho Streaming để xử lý nhanh các tin đăng gần nhau. Cửa sổ Batch 72 giờ bao phủ thêm 6 vụ có khoảng cách từ tin đầu đến tin cuối vượt 4 giờ. Một vụ kéo dài khoảng 164 giờ cần kiểm tra riêng. Mẫu chỉ gồm 29 vụ đã ghép thành công nên các tỷ lệ trên không đo được khả năng tìm lại những cặp đã bỏ sót. Chu kỳ Batch 24 giờ quyết định khi nào đối soát nếu có dữ liệu cần xử lý. Cửa sổ 72 giờ quyết định phạm vi thời gian so khớp.

![Độ trải thời gian đăng](phase_0_1/events.png)

Giữ cả các ca vượt 4 giờ trong bộ thử để đo giá trị của đối soát. Trong [phân bố theo ngày ghi nhận](phase_0_1/canonical_events.csv) cần phân biệt ngày xảy ra và ngày có tin đầu tiên. Gold có 1.188 vụ theo tin Anh và 308 theo tin Việt. [Theo địa điểm](phase_0_1/canonical_locations.csv), Hoa Kỳ có 1.118 vụ và Việt Nam 308. Độ phủ nguồn ảnh hưởng mạnh đến so sánh giữa nước.

| Trường Silver trên 3.228 bài tai nạn | Kiểu | Thiếu | Số giá trị khác nhau |
|---|---|---:|---:|
| Văn bản địa điểm | Chuỗi | 27,54% | 1.511 |
| Thành phố | Chuỗi | 68,99% | 489 |
| Phương tiện | Mảng chuỗi | 24,97% | 233 tổ hợp |
| Số tử vong | Số nguyên | 71,31% | 24 |
| Số bị thương | Số nguyên | 81,07% | 27 |

Khi tổng hợp, cần xem thêm tỷ lệ vụ có số liệu. Không cộng lại thương vong từ nhiều bài cùng vụ.

## 7. Yêu cầu đối với từng thành phần

### 7.1. Xử lý và lưu trữ

- Chuẩn hóa, lọc và trích xuất có thể chia theo bài. Khử trùng phải đối chiếu theo khóa và nội dung. Ghép vụ phải truy cập ứng viên liên bài và giữ nhất quán khi nhiều nguồn đưa tin cùng lúc. Trong [lần chạy kiểm tra 512 bài trước đây](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_smoke_20261226.json), chuẩn hóa ghi nhận 40,72 giây cho 1.024 dòng và trích xuất 18,66 giây cho 18 bài. Đây là thời gian từng bước, có thể chồng lấn. Ưu tiên đo CPU theo ngôn ngữ, độ dài và tỷ lệ phải trích xuất trước khi cân nhắc xử lý phân tán.
- Streaming cần xử lý gia tăng theo thay đổi thực, có thể dồn hàng nghìn tin. Batch chỉ làm khi có thay đổi cần đối soát, với ngữ cảnh trượt 72 giờ. Lấy 3.015 và 7.676 bài đăng/ngày làm hai quy mô đầu vào giả định trước lọc. Chưa đo được số thay đổi thực trong chu kỳ 24 giờ mới. Tách riêng tải nền 1,42 triệu URL khi thử backfill.
- Bronze chủ yếu ghi thêm. Cần đọc theo thời gian, giữ lịch sử và phục hồi từ checkpoint. Nhật ký pipeline lịch sử ghi 458.547 insert, 1.814 update, 5.171 không đổi và 110 cũ hơn. Trong số ghi mới hoặc sửa, 99,61% là insert. Trạng thái A2 ngày 28/11 có 25.299 insert, 3 update và 6.349 không đổi. Hai mẫu có phạm vi khác nhau. Dung lượng hiện có chưa đủ lý do bắt buộc phân tán. Chỉ cân nhắc khi một máy không đạt thời hạn xử lý, độ sẵn sàng hoặc giới hạn dung lượng sau dự phòng.

### 7.2. Kafka và độ trễ

RSS mỗi 300 giây, Producer quét Bronze mỗi 5 giây. Consumer xử lý ngay khi nhận Kafka. Streaming ghép trong 4 giờ. Batch theo đồng hồ chạy mỗi 86.400 giây khi có việc, không cố định lúc nửa đêm. Cửa sổ Batch 72 giờ độc lập với chu kỳ. Backfill, force batch và phục hồi giữ nguyên.

Đo riêng thời điểm đăng → lấy được bài → ghi Bronze → gửi Kafka → công bố Gold → dashboard đọc phiên bản mới. Nguồn có thể cập nhật feed muộn. Chu kỳ quét chỉ là thời gian chờ danh nghĩa khi hệ thống rảnh. Với tốc độ tham khảo 7,345 bài/s, nếu đến 5.134 bài một lần thì sau 300 giây còn khoảng 2.931 bài, giả sử không có lượng đến thêm. Cần theo dõi tuổi bản ghi cũ nhất, lag và thời gian tiêu backlog. Chỉ xác nhận sau ghi bền, kiểm tra replay khi tiến trình chết giữa ghi và xác nhận. Đặt thời hạn giữ dữ liệu dài hơn gián đoạn cộng thời gian bắt kịp đã đo.

### 7.3. Dashboard truy vấn gì?

Theo [mã đọc Gold](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/dashboard/data.py) và [giao diện thống kê](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/dashboard/accidents.py), khi chưa có dữ liệu trong bộ nhớ đệm, dashboard tải bốn tập kết quả từ kho được chọn. Với bản chính thức, đó là 1.496 vụ, 3.228 bài, 1.533 liên kết và 1.695 mục chờ xem xét, tổng cộng 7.952 dòng. Hai tập vụ và bài được sắp xếp theo thời gian. Giao diện tiếp tục lọc và tổng hợp trên dữ liệu đã tải.

| Nhu cầu | Thao tác cần kiểm tra khi dữ liệu tăng |
|---|---|
| Tổng quan, hôm nay, xu hướng | Đếm theo mã vụ duy nhất, lọc ngày ghi nhận đầu tiên theo giờ Việt Nam, nhóm theo ngày, tuần, tháng |
| Bản đồ và địa phương | Lọc theo quốc gia, tỉnh/bang, thành phố và ngôn ngữ, đếm vụ theo khu vực |
| Tra cứu và kiểm duyệt | Tìm theo địa điểm, phương tiện hoặc mã vụ, đối chiếu bài nguồn qua liên kết và xem hàng chờ |

[Gold chính thức thiếu ngày xảy ra ở 1.287 vụ](phase_0_1/canonical_profile.csv). Vì vậy, biểu đồ theo ngày ghi nhận phản ánh lúc báo chí đưa tin lần đầu trong dữ liệu. Khi đánh giá hiệu năng, nên đo riêng thời gian tải lần đầu, thời gian lọc khi đã có bộ nhớ đệm và bộ nhớ dùng cho bốn tập kết quả. Chưa có nhật ký truy cập để xác định số người dùng đồng thời hay số truy vấn mỗi giây.

Các phép nhóm theo thời gian, địa lý và tổng thương vong lặp lại trên nhiều màn hình. JOIN quan trọng khi tra từ vụ sang bài, dù nhiều phép lọc thực hiện trong bộ nhớ. Kiểm thử lọc theo nguồn, ngôn ngữ, khoảng ngày và phương tiện, đếm distinct event_id sau nối. Dashboard đọc nhiều theo chức năng, pipeline ghi theo lượt và có thể sửa liên kết, số thương vong hoặc trạng thái review. Cần giao dịch nhất quán giữa vụ, bài và liên kết, độc giả chỉ thấy phiên bản hoàn chỉnh. Chưa có tỷ lệ đọc/ghi thực đo. Dùng 1 và 5 phiên đọc đồng thời với một lượt công bố làm kịch bản giả định.

## 8. Mục tiêu định lượng đề xuất

Các ngưỡng dưới đây là tiêu chí cho lần thử tiếp theo. Chưa có kết quả nghiệm thu trên toàn bộ kho.

| Thành phần | Chỉ số | Tải hoặc số đo có sẵn | Mục tiêu đề xuất | Cơ sở |
|---|---|---|---|---|
| Streaming | Thông lượng | 295 thay đổi trung vị, đỉnh 5.134/5 phút | ≥1 bài/s thông thường, ≥18 bài/s ở đỉnh | Xử lý hết một lượt trong 300 giây |
| Streaming | P95 latency | Lần kiểm tra cũ khoảng 64,58 giây từ Kafka đến công bố | ≤120 giây từ Bronze đến hiển thị ở tải thường | Giữ dư thời gian trước lượt RSS kế tiếp, cần đo thêm UI |
| Batch | Thời gian | Force batch mẫu 3,90 giây, chưa có số đo 24 giờ | ≤1 giờ ở tải ngày P95, vẫn đạt SLA Streaming | Để thời gian khôi phục và xử lý lại trong ngày, đo cả thời gian chặn Stream |
| Storage | Tăng/năm | 17,29 GB đã đo | Dự trù thêm 20,21 GB hoặc 91,08 GB tùy độ phủ, cộng chi phí ngoài mô hình | Hai kịch bản mục 5 |
| Database | P95 truy vấn | 7.952 dòng tải khi đọc bản cũ, chưa có latency | ≤1 giây khi đã cache, ≤3 giây tải đầu | Mục tiêu tương tác khi lọc, tách riêng thời gian vẽ |
| Broker | Tốc độ tiếp nhận | Khoảng cao điểm backfill 49,42 dòng/s | Thử 50 message/s và một đợt 5.134 message | Giả định mỗi thay đổi tạo một message, đo cả byte/s và lag |
| Recovery | Mất hoặc nhân đôi | Chưa có số đo sự cố thực | 0 mất sau ACK, 0 ghi trùng theo khóa và phiên bản | Bảo toàn số vụ và thương vong sau replay |

## 9. Đề xuất workload benchmark

**Dùng 3.000 bài cho vòng sàng lọc nhanh.** Mẫu này gần trung vị ngày đăng trong kho nhưng nhỏ hơn số quan sát trực tiếp ngày 26/12 và nhỏ hơn ngữ cảnh 72 giờ. Ở 7,345 bài/s trên mẫu 512 bài từ 4 nguồn, ngoại suy tuyến tính mất khoảng 408 giây, còn 192 giây cho khởi động và kiểm tra. Trần lý thuyết 4.407 bài/10 phút, chưa tính chi phí cố định. Không cam kết tốc độ đó khi tỷ lệ tai nạn hoặc kích thước văn bản thay đổi.

Giữ thứ tự thời gian và cụm cùng vụ, phân tầng theo nguồn, ngôn ngữ (xấp xỉ 32% Việt, 68% Anh trong kho), độ dài, URL cập nhật và giờ cao điểm. Chuẩn bị riêng tập kiểm tra nghiệp vụ có nhãn độc lập gồm tin sau 4 giờ, sau 72 giờ, thiếu địa điểm và bài ngoài phạm vi. Không dùng tập tăng cường tai nạn để ước lượng tỷ lệ tự nhiên.

| Bài thử | Quy mô đề xuất | Cách đánh giá |
|---|---|---|
| Bình thường | 3.000 đầu vào, đánh dấu từng nhóm khoảng 295 thay đổi | Replay tăng tốc để đo thông lượng. Đo riêng một lượt theo nhịp thật để tính độ trễ |
| Cao điểm | 5.134 thay đổi dồn một lần, nguồn lệch | Đo lag sau 300 và 600 giây, ghi chưa hoàn thành nếu còn tồn, không bỏ đuôi chậm |
| Batch | Nạp sẵn ngữ cảnh 9.177 rồi 22.235 bài, đối soát phần thay đổi | Tách thời gian chuẩn bị, thời gian chạy và tải ảnh hưởng Streaming. Kiểm tra thêm lượt rỗng |
| Lịch sử | Đọc metadata toàn kho, xử lý từng mẫu 3.000 bài liên tiếp | Đo bài/s, MB/s, RAM đỉnh, tệp/s và độ trễ khi RSS cùng đến. Chạy quy mô lớn riêng nếu cần |
| Phục hồi | 3.000 bài có bản lặp và cập nhật, ngắt sau ghi trước ACK | So khóa, phiên bản, số vụ, liên kết, backlog và thời gian phục hồi với lượt không ngắt |
| Phân tích | Snapshot 1.496 vụ, 1 và 5 phiên đọc, có ghi song song | Đối chiếu kết quả, đo P50/P95 khi cache lạnh và nóng |

Giữ chung dữ liệu, phần cứng, tài nguyên, chế độ bền vững và thời gian đo. Chạy lặp cùng kịch bản, lưu cả lần lỗi. Loại lựa chọn làm mất dữ liệu, sai kết quả hoặc không đạt độ trễ cần thiết. Trong nhóm đạt, so CPU, RAM, dung lượng, khả năng vận hành và chi phí trên cùng lượng công việc. Với lọc tin cần đo recall và precision trên nhãn độc lập, với ghép vụ đo cả ghép nhầm và bỏ sót cặp.

## 10. Giới hạn và kết luận

- Việc kiểm kê trực tiếp không bao phủ các trang lưu trữ không công khai, nguồn chặn truy cập, ngày không parse được hay feed đã cắt bớt. Hai lần chốt website và kho không đồng thời. Không dùng lượng đã crawl làm tổng bài xuất bản.
- Silver và Gold có nhiều phiên bản. Chưa có lượt A2 hiện hành chạy đủ lịch sử, chưa có nhãn chuẩn độc lập, số đo Kafka theo giây, số phiên sử dụng thực hoặc độ trễ dashboard đầu cuối. Các ngưỡng đề xuất cần kiểm chứng.
- Phân tích này chỉ đọc kho, không tạo dataset benchmark, không chạy lại A2 hay so sánh công nghệ. Thay đổi lịch Batch là yêu cầu cấu hình riêng. Khi triển khai cần kiểm tra phiên bản Silver vì dấu nhận dạng xử lý bao gồm tệp cấu hình.

**Kết luận.** A2 cần xử lý gia tăng gần thời gian thực, chịu được các đợt vài nghìn bài, tra cứu ngữ cảnh hàng chục nghìn URL và nạp lại lịch sử quy mô triệu bài mà không đếm trùng vụ. Ưu tiên tính đúng, khả năng phục hồi, độ trễ khi Batch chạy đồng thời và chi phí lưu phiên bản. Chỉ nâng mức phân tán nếu các phép đo cùng điều kiện cho thấy một máy không đáp ứng các ngưỡng đó.

Toàn bộ [bảng số liệu CSV và biểu đồ PNG 1920 × 1080](phase_0_1) đi kèm báo cáo.
