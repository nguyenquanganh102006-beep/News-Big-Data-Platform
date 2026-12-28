# Phase 6.0 · Phân tích nào dùng được trên dữ liệu hiện tại?

**11 READY, 17 PARTIAL, 2 BLOCKED.** Dùng được ngay số vụ đã ghép, truy vết tin và theo dõi chất lượng. Với thương vong và địa lý, cần hiển thị độ phủ cạnh kết quả. Chưa đủ dữ liệu cho giờ cao điểm B3 và điểm nóng hiện trường C7. Đây là kiểm chứng dữ liệu bằng Python và Polars. Chưa đo hoặc chọn engine.

## Phạm vi và kiểm kê

- [Manifest](../phase6/data/manifest.json) khóa bản công bố song ngữ 20261201_101702_b5297a0d lúc 10:17 UTC ngày 01/12/2026. Chọn cặp Silver và Gold có mã đợt, băm và khóa bài khớp nhau. Commit phân tích gốc ghi riêng vì bản công bố không ghi commit đã sinh dữ liệu. Không dùng dữ liệu sinh cho Phase 3–4. Đọc DuckDB hiện có ở chế độ chỉ đọc, không cần nhập vào MongoDB.
- Kiểm kê [Bronze Phase 0.1](benchmark/phase_0_1_data_and_system_analysis.md) ngày 27/12 được tái tổng hợp từ bảng đã khóa. 2.404.214 dòng gồm 931.869 dòng discovery và 1.472.345 lượt thu. Có 1.418.382 URL duy nhất từ 312 miền, gồm 964.167 tiếng Anh và 454.215 tiếng Việt. Bản ghi đầu cuối, loại thu, độ trễ và mốc crawl trong manifest và I2. Không suy tỷ lệ hao hụt từ Bronze tháng 12 sang Silver ngày 01/12.
- Silver có 238.106 khóa thuộc 260 nguồn. Khử 1.687 bài trùng, giữ 203 ứng viên nghi trùng trong 236.419 bài. Bộ lọc xác định 3.228 bài tai nạn, 77.957 bài ngoài phạm vi, 155.234 chưa chắc. Tệp trích xuất có 3.321 dòng gồm 93 dòng tham chiếu ngoài mẫu ghép. Phiên bản trích xuất và cấu hình matching thực tế nằm trong manifest. Đợt cũ dùng bán kính chính 48 giờ, không gán ngược cấu hình A2 hiện nay.
- Gold canonical có 1.533 liên kết và 1.695 bài pending tách biệt. DuckDB kiểm tra độc lập số vụ, tổng hai trường thương vong và số liên kết so với Polars. Số bài từng vụ khớp tập thành viên. Provisional theo manifest có 1.518 vụ, 1.555 liên kết và 1.673 pending. Bản công bố này không có bảng merged riêng. Cơ chế phủ thay đổi trong [serving A2](../src/a2/serving.py) không được áp dụng lại ở đây. Không cộng hai hình chiếu.

## Chất lượng và giới hạn

[Kiểm kê trường](../phase6/reports/tables/quality.csv) ghi kiểu, NULL, tỷ lệ thiếu kể cả chuỗi rỗng hoặc danh sách rỗng, số giá trị phân biệt có dữ liệu, ba giá trị thường gặp và miền số hoặc thời gian. Dữ liệu văn bản nhạy cảm được băm. Ô invalid hoặc outlier trống nghĩa là chưa có phép kiểm phù hợp. Kiểm tra số âm, số bài dưới một, ngày sai định dạng và thứ tự thời gian. Ngưỡng 1,5 IQR chỉ gắn cờ, không loại tự động. G1 tính trên tập đủ điều kiện, bảng audit extracted gồm cả 93 dòng tham chiếu.

So khớp 3.228 khóa trích xuất và Gold không phát hiện sai khác ở source, language, country, fatalities và injuries. Có cờ trích xuất ở 3.226 bài. Cờ có thể phản ánh thiếu một thuộc tính. Đánh giá này kiểm tra nhất quán nội bộ, chưa có nhãn độc lập để đo recall hoặc độ đúng của từng con số.

Ngày xảy ra lấy từ incident_date. Giờ xảy ra cần time_occurred có bằng chứng. Thời gian công bố tin tính từ published_at của thành viên, thời điểm thu theo metadata từng loại Bronze, thời gian nhập theo ingested_at và cập nhật sự kiện theo updated_at. Mọi mốc có múi giờ quy về UTC. Ngày xảy ra thuần lịch giữ nguyên. Không tính độ trễ xuyên hai cohort. Trong catalog, 238 bài thiếu pub_date. Có 5 bài có pub_date sau mốc công bố. Một số mốc Silver kể cả năm 1997 và sau giờ khóa cần kiểm tra lại timezone của nguồn.

## Phát hiện và thứ tự cải thiện

1. Ưu tiên kiểm tra 1.695 bài pending và thu bằng chứng ngày giờ. Chỉ 209 vụ có ngày xảy ra. Tháng 11 có 414 vụ ghi nhận lần đầu, gấp hơn hai lần tháng 10 với 206 vụ. Sự thay đổi độ phủ nguồn và lượng tin có thể tạo chênh lệch này. Không suy ra rủi ro thực tế.
2. Tách giá trị chưa biết khỏi số 0. Tổng 767 tử vong chỉ có cơ sở trên 531 vụ và 850 bị thương trên 353 vụ. Trong 179 vụ biết có người bị thương nhưng chưa biết tử vong, gán 0 sẽ làm sai nhóm E2.
3. Giữ bằng chứng quốc gia theo từng trường. 512 vụ dựa vào văn bản, 539 qua đối chiếu địa danh, 3 theo dòng địa danh và 442 theo nhà xuất bản. Xác minh mã hành chính trước khi geocode. Không gửi địa chỉ ra ngoài.
4. Lưu cohort Bronze và lịch hoạt động nguồn để đo funnel cùng đợt. Lưu độ chính xác thời gian, múi giờ và câu bằng chứng để xử lý 361 vụ có cụm giờ trong bài.

![Tháng ghi nhận](../phase6/reports/figures/months.svg)
![Tình trạng](../phase6/reports/figures/A4.svg)
![Mức độ](../phase6/reports/figures/E2.svg)
![Khoảng đưa tin](../phase6/reports/figures/F4.svg)
![Quốc gia](../phase6/reports/figures/C1.svg)
![Thế giới](../phase6/reports/figures/C4_world.svg)
![Việt Nam](../phase6/reports/figures/C4_VNM.svg)
![Tâm thành phố](../phase6/reports/figures/C5_cities.svg)

## Cách đọc và tái lập

[Xem lệnh chạy và kiểm thử](../phase6/README.md) · [CSV tổng hợp](../phase6/reports/tables/features.csv) · [Thiết kế truy vấn](phase6_1_query_design.md).

Mỗi chiều 0–2 điểm. Coverage tính theo tiêu chí đủ điều kiện từng chức năng, 2 nếu đủ hết, 1 nếu có một phần. Correctness đạt 2 khi kiểm được đầy đủ theo hợp đồng, 1 nếu còn giới hạn, 0 nếu thiếu đầu vào bắt buộc. Value đạt 2 khi trả lời được ít nhất một phần câu hỏi. Replay tính cả khả năng tái lập chẩn đoán thiếu dữ liệu. Incremental đánh giá khả năng cập nhật theo khóa hoặc tính lại nhóm, chưa đo chi phí. Điểm chỉ hỗ trợ đọc. B3 và C7 chỉ cung cấp chẩn đoán.

| Chức năng | Trạng thái | Đủ điều kiện | /10 | Kết quả |
|---|---|---:|---:|---|

| A1 · Số vụ | READY | 1496/1496 | 10 | [AQ1.A1](../phase6/results/expected_queries/AQ1.A1.json) |
| A2 · Tổng số người tử vong | PARTIAL | 531/1496 | 8 | [AQ1.A2](../phase6/results/expected_queries/AQ1.A2.json) |
| A3 · Tổng số người bị thương | PARTIAL | 353/1496 | 8 | [AQ1.A3](../phase6/results/expected_queries/AQ1.A3.json) |
| A4 · Phân bố thương vong | PARTIAL | 709/1496 | 8 | [AQ1.A4](../phase6/results/expected_queries/AQ1.A4.json) |
| A5 · So sánh kỳ | PARTIAL | 1496/1496 | 8 | [AQ2.A5](../phase6/results/expected_queries/AQ2.A5.json) |
| B1 · Số vụ theo kỳ | PARTIAL | 209/1496 | 8 | [AQ2.B1](../phase6/results/expected_queries/AQ2.B1.json) |
| B2 · Thương vong theo kỳ | PARTIAL | 152/1496 | 8 | [AQ2.B2](../phase6/results/expected_queries/AQ2.B2.json) |
| B3 · Giờ xảy ra | BLOCKED | 0/1496 | 2 | [AQ2.B3](../phase6/results/expected_queries/AQ2.B3.json) |
| B4 · Ngày trong tuần | PARTIAL | 209/1496 | 7 | [AQ2.B4](../phase6/results/expected_queries/AQ2.B4.json) |
| B6 · Lễ và Tết tại Việt Nam | PARTIAL | 10/303 | 7 | [AQ2.B6](../phase6/results/expected_queries/AQ2.B6.json) |
| C1 · Số vụ theo quốc gia | PARTIAL | 1496/1496 | 9 | [AQ3.C1](../phase6/results/expected_queries/AQ3.C1.json) |
| C2 · Số vụ theo địa phương | PARTIAL | 1491/1496 | 7 | [AQ3.C2](../phase6/results/expected_queries/AQ3.C2.json) |
| C3 · Thương vong theo địa phương | PARTIAL | 744/1496 | 7 | [AQ3.C3](../phase6/results/expected_queries/AQ3.C3.json) |
| C4 · Bản đồ hành chính | PARTIAL | 1496/1496 | 8 | [AQ3.C4](../phase6/results/expected_queries/AQ3.C4.json) |
| C5 · Bản đồ thành phố | PARTIAL | 485/1496 | 7 | [AQ3.C5](../phase6/results/expected_queries/AQ3.C5.json) |
| C7 · Điểm nóng hiện trường | BLOCKED | 0/1496 | 2 | [AQ3.C7](../phase6/results/expected_queries/AQ3.C7.json) |
| E2 · Nhóm mức độ nghiêm trọng | PARTIAL | 530/1496 | 8 | [AQ1.E2](../phase6/results/expected_queries/AQ1.E2.json) |
| E4 · Thương vong mỗi vụ | PARTIAL | 747/1496 | 7 | [AQ1.E4](../phase6/results/expected_queries/AQ1.E4.json) |
| F1 · Nguồn đưa tin | READY | 236419/236419 | 10 | [AQ5.F1](../phase6/results/expected_queries/AQ5.F1.json) |
| F2 · Ngôn ngữ bài và vụ | READY | 1496/1496 | 9 | [AQ5.F2](../phase6/results/expected_queries/AQ5.F2.json) |
| F3 · Số bài và nguồn trên vụ | READY | 1496/1496 | 9 | [AQ5.F3](../phase6/results/expected_queries/AQ5.F3.json) |
| F4 · Khoảng đưa tin | READY | 29/29 | 9 | [AQ5.F4](../phase6/results/expected_queries/AQ5.F4.json) |
| G1 · Thiếu trường ở hai cấp | READY | 3228/3228 | 9 | [AQ4.G1](../phase6/results/expected_queries/AQ4.G1.json) |
| G2 · Phân bố nhãn | READY | 236419/236419 | 10 | [AQ4.G2](../phase6/results/expected_queries/AQ4.G2.json) |
| G3 · Tỷ lệ ghép vụ | READY | 3228/3228 | 9 | [AQ7.G3](../phase6/results/expected_queries/AQ7.G3.json) |
| H1 · Tìm từ khóa | READY | 3228/3228 | 10 | [AQ6.H1](../phase6/results/expected_queries/AQ6.H1.json) |
| H2 · Bộ lọc kết hợp | READY | 1496/1496 | 10 | [AQ6.H2](../phase6/results/expected_queries/AQ6.H2.json) |
| H3 · Chi tiết sự kiện | READY | 1496/1496 | 10 | [AQ5.H3](../phase6/results/expected_queries/AQ5.H3.json) |
| I1 · Đối chiếu các lớp | PARTIAL | 238106/238106 | 8 | [AQ7.I1](../phase6/results/expected_queries/AQ7.I1.json) |
| I2 · Tải thu thập | PARTIAL | 1472345/1472345 | 8 | [AQ7.I2](../phase6/results/expected_queries/AQ7.I2.json) |

### A1 · Số vụ · READY

Có bao nhiêu vụ riêng biệt? **1496 vụ riêng biệt là mẫu số tính độ phủ, mỗi vụ có trọng số bằng nhau dù nhiều bài.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id. Khóa không null và duy nhất trên canonical.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.A1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Chỉ gồm vụ đã ghép trong kho này. Cải thiện · Kiểm tra khóa sau mỗi lần ghép lại.

- coverage 2/2 · 1496/1496
- correctness 2/2 · Khóa không null và duy nhất trên canonical.
- value 2/2 · 1496 vụ riêng biệt là mẫu số tính độ phủ, mỗi vụ có trọng số bằng nhau dù nhiều bài.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### A2 · Tổng số người tử vong · PARTIAL

Ghi nhận bao nhiêu người tử vong? **767 người trên 531/1496 vụ biết số tử vong, gồm 15 vụ ghi 0. Có 113 vụ trên ngưỡng IQR cần đối chiếu bằng chứng.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities. Chỉ cộng số nguyên không âm. Không có số hợp lệ thì tổng null. Giữ ngoại lệ để rà soát.

**531/1496 (35.5%)** đủ điều kiện, 965 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.A2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Tổng đã biết có thể thiếu do tin chưa cập nhật. Cải thiện · Đối chiếu cực trị với bản tin gốc.

- coverage 1/2 · 531/1496
- correctness 1/2 · Tổng đã biết có thể thiếu do tin chưa cập nhật.
- value 2/2 · 767 người trên 531/1496 vụ biết số tử vong, gồm 15 vụ ghi 0. Có 113 vụ trên ngưỡng IQR cần đối chiếu bằng chứng.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### A3 · Tổng số người bị thương · PARTIAL

Ghi nhận bao nhiêu người bị thương? **850 người trên 353/1496 vụ biết số bị thương, gồm 54 vụ ghi 0. Có 26 vụ trên ngưỡng IQR cần đối chiếu bằng chứng.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_injuries. Chỉ cộng số nguyên không âm. Không có số hợp lệ thì tổng null. Giữ ngoại lệ để rà soát.

**353/1496 (23.6%)** đủ điều kiện, 1143 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.A3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Tổng đã biết có thể thiếu do tin chưa cập nhật. Cải thiện · Đối chiếu cực trị với bản tin gốc.

- coverage 1/2 · 353/1496
- correctness 1/2 · Tổng đã biết có thể thiếu do tin chưa cập nhật.
- value 2/2 · 850 người trên 353/1496 vụ biết số bị thương, gồm 54 vụ ghi 0. Có 26 vụ trên ngưỡng IQR cần đối chiếu bằng chứng.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### A4 · Phân bố thương vong · PARTIAL

Có bao nhiêu vụ thuộc từng nhóm? **695 vụ có ít nhất một chỉ số dương. 787/1496 vụ chưa đủ dữ liệu phân loại dứt khoát.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries. Dương ở một trường là có thương vong. Chỉ cặp (0,0) xác nhận không có. E2 ưu tiên tử vong.

**709/1496 (47.4%)** đủ điều kiện, 787 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.A4.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý. Cải thiện · Ghi rõ bằng chứng phủ định cho từng trường hợp 0.

- coverage 1/2 · 709/1496
- correctness 1/2 · Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý.
- value 2/2 · 695 vụ có ít nhất một chỉ số dương. 787/1496 vụ chưa đủ dữ liệu phân loại dứt khoát.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### A5 · So sánh kỳ · PARTIAL

Lượng ghi nhận và thương vong thay đổi ra sao? **Ngày chốt 2026-12-01 có 13 vụ, hôm trước 25. Ngày chốt chưa hết nên chưa thể kết luận xu hướng.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries, first_published_at. Ngày UTC theo tin đầu. Tuần từ thứ Hai. Kỳ hiện tại dở dang, kỳ trước đầy đủ. Mẫu 0 hoặc thiếu cho % null.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.A5.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Hôm nay cố định theo snapshot 2026-12-01T10:17:29.756800+00:00. Không ngoại suy ngoài dữ liệu. Cải thiện · So khớp cùng giờ chốt khi có watermark.

- coverage 2/2 · 1496/1496
- correctness 1/2 · Hôm nay cố định theo snapshot 2026-12-01T10:17:29.756800+00:00. Không ngoại suy ngoài dữ liệu.
- value 2/2 · Ngày chốt 2026-12-01 có 13 vụ, hôm trước 25. Ngày chốt chưa hết nên chưa thể kết luận xu hướng.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### B1 · Số vụ theo kỳ · PARTIAL

Mỗi ngày, tuần, tháng, quý và năm ghi nhận bao nhiêu? **209/1496 vụ có ngày xảy ra, 1496 có ngày đăng đầu. Hai chuỗi có mẫu số riêng. Đỉnh ghi nhận 2026-11-29 có 47 vụ.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, first_published_at, incident_date. reported theo đăng đầu UTC, occurred theo ngày trích xuất. Tuần từ thứ Hai. Chỉ kỳ có vụ, tổng rỗng null.

**209/1496 (14.0%)** đủ điều kiện, 1287 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.B1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng. Cải thiện · Tách cờ năm suy luận và đánh dấu ngày không quan sát.

- coverage 1/2 · 209/1496
- correctness 1/2 · Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng.
- value 2/2 · 209/1496 vụ có ngày xảy ra, 1496 có ngày đăng đầu. Hai chuỗi có mẫu số riêng. Đỉnh ghi nhận 2026-11-29 có 47 vụ.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### B2 · Thương vong theo kỳ · PARTIAL

Mỗi ngày, tuần, tháng, quý và năm ghi nhận bao nhiêu? **209/1496 vụ có ngày xảy ra, 1496 có ngày đăng đầu. Hai chuỗi có mẫu số riêng. 60/321 ngày có tin thiếu cả hai số cho mọi vụ.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries, first_published_at, incident_date. reported theo đăng đầu UTC, occurred theo ngày trích xuất. Tuần từ thứ Hai. Chỉ kỳ có vụ, tổng rỗng null.

**152/1496 (10.2%)** đủ điều kiện, 1344 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.B2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng. Cải thiện · Tách cờ năm suy luận và đánh dấu ngày không quan sát.

- coverage 1/2 · 152/1496
- correctness 1/2 · Độ phủ đầu mục tính trên trục xảy ra. Năm có thể được suy từ ngày đăng.
- value 2/2 · 209/1496 vụ có ngày xảy ra, 1496 có ngày đăng đầu. Hai chuỗi có mẫu số riêng. 60/321 ngày có tin thiếu cả hai số cho mọi vụ.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### B3 · Giờ xảy ra · BLOCKED

Có thể phân tích giờ cao điểm không? **0/1496 vụ có timestamp, 361 vụ có cụm giờ trong bài liên kết. Cụm văn bản chưa đủ xác minh giờ địa phương.**

Nguồn Gold canonical events, articles, event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm time_occurred, extraction_payload.incident_time_text, article_key, event_id. Chỉ timestamp sự cố. Các khung 07–09 và 16–19 UTC là tham số kiểm tra, không đại diện giờ cao điểm địa phương.

**0/1496 (0.0%)** đủ điều kiện, 1496 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.B3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Không gán giờ đăng hoặc nửa đêm cho ngày thiếu giờ. Cải thiện · Trích câu bằng chứng, chuẩn hóa ngày, giờ, múi giờ và độ chính xác trước khi gộp.

- coverage 0/2 · 0/1496
- correctness 0/2 · Không gán giờ đăng hoặc nửa đêm cho ngày thiếu giờ.
- value 0/2 · 0/1496 vụ có timestamp, 361 vụ có cụm giờ trong bài liên kết. Cụm văn bản chưa đủ xác minh giờ địa phương.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 0/2 · Thiếu dữ liệu để cập nhật.

### B4 · Ngày trong tuần · PARTIAL

Ngày thường và cuối tuần khác nhau ra sao? **63 vụ cuối tuần trên 202 ngày lịch, 146 vụ trong tuần trên 504 ngày. Cần chuẩn hóa theo ngày.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, incident_date. Theo ngày xảy ra. Đếm ngày lịch từ min đến max và ngày có vụ riêng. Hai dòng cuối tổng hợp lại bảy dòng đầu.

**209/1496 (14.0%)** đủ điều kiện, 1287 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.B4.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Khoảng trống có thể do thiếu tin. Cải thiện · Bổ sung nhật ký độ phủ nguồn từng ngày.

- coverage 1/2 · 209/1496
- correctness 1/2 · Khoảng trống có thể do thiếu tin.
- value 2/2 · 63 vụ cuối tuần trên 202 ngày lịch, 146 vụ trong tuần trên 504 ngày. Cần chuẩn hóa theo ngày.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### B6 · Lễ và Tết tại Việt Nam · PARTIAL

Ghi nhận mỗi ngày trong kỳ nghỉ so với trước và sau thế nào? **1 vụ trong 14 ngày nghỉ và 9 vụ trong 28 ngày đối chiếu. Mẫu nhỏ chỉ mô tả lượng ghi nhận.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries, incident_date, country, country_method. [Lịch nghỉ công chức 2026](https://xaydungchinhsach.chinhphu.vn/de-xuat-phuong-an-nghi-tet-am-lich-nghi-le-quoc-khanh-nam-2026-119251002130522291.htm) gồm cuối tuần. So hai khoảng liền kề dài bằng kỳ nghỉ, loại publisher_default và phương pháp không rõ. Mẫu số là số ngày lịch, độ phủ đầu mục là tỷ lệ vụ VN trong sáu khoảng.

**10/303 (3.3%)** đủ điều kiện, 293 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ2.B6.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Chỉ Việt Nam. Ngày thiếu tin không chứng minh vắng tai nạn. Không suy luận nhân quả. Cải thiện · Xác minh lịch riêng từng quốc gia và độ phủ nguồn theo ngày.

- coverage 1/2 · 10/303
- correctness 1/2 · Chỉ Việt Nam. Ngày thiếu tin không chứng minh vắng tai nạn. Không suy luận nhân quả.
- value 2/2 · 1 vụ trong 14 ngày nghỉ và 9 vụ trong 28 ngày đối chiếu. Mẫu nhỏ chỉ mô tả lượng ghi nhận.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### C1 · Số vụ theo quốc gia · PARTIAL

Nước nào xuất hiện nhiều và dựa trên bằng chứng nào? **United States đứng đầu với 1118 vụ, gồm 412 vụ suy theo nguồn. Cần giữ bộ lọc căn cứ khi đối chiếu các nước.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, country, country_method. text là ngữ cảnh bài, inferred là tra địa danh, dateline là dòng địa danh, publisher là giả định. Không rõ căn cứ vào unclassified. Unknown dành cho thiếu tên nước.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Cải thiện · Kiểm tra mẫu bài có country_method=publisher_default.

- coverage 2/2 · 1496/1496
- correctness 1/2 · Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước.
- value 2/2 · United States đứng đầu với 1118 vụ, gồm 412 vụ suy theo nguồn. Cần giữ bộ lọc căn cứ khi đối chiếu các nước.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### C2 · Số vụ theo địa phương · PARTIAL

Có thể chia nhỏ số vụ tới cấp hành chính nào? **1491 vụ có địa phương. Chỉ 3 vụ đủ khóa phường, nên xem cả cấp rộng hơn.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, country, country_method, province, region, city, district, ward. Khóa gồm nước, cấp, cha và tên chuẩn Unicode. ADM1 ghép bí danh duy nhất, tên chưa khớp giữ dạng chuẩn văn bản. Quận cần tỉnh, phường cần quận. Không cộng chéo các cấp.

**1491/1496 (99.7%)** đủ điều kiện, 5 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Thiếu tên cha có thể làm trùng tên thành phố. Cải thiện · Lưu mã hành chính theo phiên bản và khóa cha.

- coverage 1/2 · 1491/1496
- correctness 1/2 · Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Thiếu tên cha có thể làm trùng tên thành phố.
- value 2/2 · 1491 vụ có địa phương. Chỉ 3 vụ đủ khóa phường, nên xem cả cấp rộng hơn.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### C3 · Thương vong theo địa phương · PARTIAL

Nơi nào có số liệu tử vong hoặc bị thương? **747/1491 vụ có địa phương nhưng thiếu cả hai chỉ số. Tổng địa phương chỉ phản ánh phần đã biết.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, country, country_method, province, region, city, district, ward, total_fatalities, total_injuries. Khóa gồm nước, cấp, cha và tên chuẩn Unicode. ADM1 ghép bí danh duy nhất, tên chưa khớp giữ dạng chuẩn văn bản. Quận cần tỉnh, phường cần quận. Không cộng chéo các cấp. Chỉ cộng số không âm, NULL khi toàn bộ thiếu.

**744/1496 (49.7%)** đủ điều kiện, 752 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Chưa có mẫu số lưu lượng để xếp hạng an toàn. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Cải thiện · Ưu tiên đối soát nơi coverage thấp.

- coverage 1/2 · 744/1496
- correctness 1/2 · Chưa có mẫu số lưu lượng để xếp hạng an toàn. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước.
- value 2/2 · 747/1491 vụ có địa phương nhưng thiếu cả hai chỉ số. Tổng địa phương chỉ phản ánh phần đã biết.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### C4 · Bản đồ hành chính · PARTIAL

Bao nhiêu vụ gắn được vào biên giới nước và tỉnh/bang? **Có 0 vụ ngoài bản đồ quốc gia. Cấp tỉnh/bang chỉ ghép 658/1496 vụ, thiếu 838 vụ nên màu trống chưa chứng minh an toàn.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, country, country_method, province, region, city, district, ward. Coverage chính tính theo quốc gia. Mỗi cấp có mẫu số riêng, tỉnh Việt Nam quy đổi 34 đơn vị trên bản đồ.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C4.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Natural Earth và geoBoundaries trong src/config/map_boundaries/manifest.json chỉ có ADM1 cho 10 nước. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Cải thiện · Bổ sung địa giới có phiên bản cho các nước còn thiếu.

- coverage 2/2 · 1496/1496
- correctness 1/2 · Natural Earth và geoBoundaries trong src/config/map_boundaries/manifest.json chỉ có ADM1 cho 10 nước. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước.
- value 2/2 · Có 0 vụ ngoài bản đồ quốc gia. Cấp tỉnh/bang chỉ ghép 658/1496 vụ, thiếu 838 vụ nên màu trống chưa chứng minh an toàn.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### C5 · Bản đồ thành phố · PARTIAL

Bao nhiêu vụ ghép được tâm thành phố? **485 vụ gắn được vào 259 tâm thành phố. 1011 vụ ngoài bản đồ khiến thị trấn nhỏ dễ bị thiếu.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, country, city, region, province. GeoNames cities15000 ngoại tuyến, chỉ xét tên thành phố có sẵn. Diện tích điểm tỷ lệ số vụ.

**485/1496 (32.4%)** đủ điều kiện, 1011 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C5.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Tâm tổng hợp không chỉ hiện trường. Tên duy nhất trong từ điển có thể trùng ngoài từ điển. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước. Cải thiện · Thêm mã thành phố đã xác thực và từ điển thị trấn nhỏ.

- coverage 1/2 · 485/1496
- correctness 1/2 · Tâm tổng hợp không chỉ hiện trường. Tên duy nhất trong từ điển có thể trùng ngoài từ điển. Có 442 vụ gán nước theo nguồn báo. Mức đưa tin khác nhau giữa các nước.
- value 2/2 · 485 vụ gắn được vào 259 tâm thành phố. 1011 vụ ngoài bản đồ khiến thị trấn nhỏ dễ bị thiếu.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### C7 · Điểm nóng hiện trường · BLOCKED

Có đủ vị trí chính xác để tổng hợp ô không gian? **Không có điểm hiện trường đã xác thực trong 1496 vụ. Dùng 485 lượt ánh xạ C5 sẽ tạo cụm giả.**

Nguồn Gold canonical_dashboard_events + aggregation_evidence · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, latitude, longitude, location_precision, confidence. Chỉ chấp nhận tọa độ hiện trường hợp lệ, có bằng chứng và độ chính xác. Cấm dùng tâm địa danh.

**0/1496 (0.0%)** đủ điều kiện, 1496 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ3.C7.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Gold chưa có cặp tọa độ hiện trường kèm độ chính xác. Địa chỉ thiếu số nhà hoặc giao lộ khó định vị duy nhất. Cải thiện · Thêm latitude, longitude, location_precision, confidence, provider, evidence, verified_at. Chuẩn hóa đường và giao lộ theo nước, kiểm tra ranh giới, duyệt thủ công ứng viên mơ hồ trước khi chia ô.

- coverage 0/2 · 0/1496
- correctness 0/2 · Gold chưa có cặp tọa độ hiện trường kèm độ chính xác. Địa chỉ thiếu số nhà hoặc giao lộ khó định vị duy nhất.
- value 0/2 · Không có điểm hiện trường đã xác thực trong 1496 vụ. Dùng 485 lượt ánh xạ C5 sẽ tạo cụm giả.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 0/2 · Thiếu dữ liệu để cập nhật.

### E2 · Nhóm mức độ nghiêm trọng · PARTIAL

Có bao nhiêu vụ thuộc từng nhóm? **179 vụ có người bị thương nhưng chưa biết số tử vong cần tách riêng. 966/1496 vụ chưa đủ dữ liệu phân loại dứt khoát.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries. Dương ở một trường là có thương vong. Chỉ cặp (0,0) xác nhận không có. E2 ưu tiên tử vong.

**530/1496 (35.4%)** đủ điều kiện, 966 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.E2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý. Cải thiện · Ghi rõ bằng chứng phủ định cho từng trường hợp 0.

- coverage 1/2 · 530/1496
- correctness 1/2 · Mẫu số tỷ trọng gồm tất cả vụ. Đây là quy ước phân tích, không phải phân loại pháp lý.
- value 2/2 · 179 vụ có người bị thương nhưng chưa biết số tử vong cần tách riêng. 966/1496 vụ chưa đủ dữ liệu phân loại dứt khoát.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### E4 · Thương vong mỗi vụ · PARTIAL

Mức trung bình và phần đuôi phân bố ra sao? **tử vong trung bình 1.44, P95 4.00 trên 531 vụ, bị thương trung bình 2.41, P95 8.00 trên 353 vụ. Phân vị giúp xem phần đuôi trong mẫu đã biết.**

Nguồn Gold canonical_dashboard_events · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, total_fatalities, total_injuries. Loại null riêng mỗi chỉ số. Phân vị nội suy tuyến tính. Thống kê chung lặp trên các bin, không cộng.

**747/1496 (49.9%)** đủ điều kiện, 749 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ1.E4.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Mẫu số hai chỉ số khác nhau. Cải thiện · Tăng độ phủ tin cập nhật.

- coverage 1/2 · 747/1496
- correctness 1/2 · Mẫu số hai chỉ số khác nhau.
- value 2/2 · tử vong trung bình 1.44, P95 4.00 trên 531 vụ, bị thương trung bình 2.41, P95 8.00 trên 353 vụ. Phân vị giúp xem phần đuôi trong mẫu đã biết.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### F1 · Nguồn đưa tin · READY

Nguồn nào đăng nhiều bài tai nạn và bao nhiêu vụ? **cbsnews.com đứng đầu với 1038/62052 bài tai nạn, liên kết tới 485 vụ. Số bài gồm cả tin chưa ghép.**

Nguồn Silver catalog + canonical_event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm source, pub_date, accident_label, is_duplicate, article_key, event_id. Mẫu số gồm bài giữ lại của nguồn, kể cả uncertain. Tháng đăng UTC, unknown nếu thiếu, all cho toàn kỳ.

**236419/236419 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ5.F1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Một vụ có thể được nhiều nguồn đưa tin qua nhiều tháng. Không cộng số vụ giữa các nhóm. Cải thiện · Lưu lịch hoạt động nguồn để phân biệt ngày vắng tin và ngày không thu.

- coverage 2/2 · 236419/236419
- correctness 2/2 · Mẫu số gồm bài giữ lại của nguồn, kể cả uncertain. Tháng đăng UTC, unknown nếu thiếu, all cho toàn kỳ.
- value 2/2 · cbsnews.com đứng đầu với 1038/62052 bài tai nạn, liên kết tới 485 vụ. Số bài gồm cả tin chưa ghép.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### F2 · Ngôn ngữ bài và vụ · READY

Các nguồn tin dùng ngôn ngữ nào? **0/1496 vụ có hơn một ngôn ngữ xác định. Không thể cộng số bài của 3228 đầu vào Gold để thay cho số vụ.**

Nguồn Silver catalog + Gold canonical_events, canonical_event_articles, canonical_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm article_key, is_duplicate, language, event_id. Silver bỏ trùng. Mỗi vụ đóng góp đúng một tập ngôn ngữ đã sắp xếp, kể cả unknown.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ5.F2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Độ phủ đầu mục đếm vụ có ngôn ngữ đầy đủ. Nhãn có thể mặc định từ nguồn. Cải thiện · Đối chiếu nội dung các nguồn song ngữ.

- coverage 2/2 · 1496/1496
- correctness 2/2 · Silver bỏ trùng. Mỗi vụ đóng góp đúng một tập ngôn ngữ đã sắp xếp, kể cả unknown.
- value 2/2 · 0/1496 vụ có hơn một ngôn ngữ xác định. Không thể cộng số bài của 3228 đầu vào Gold để thay cho số vụ.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### F3 · Số bài và nguồn trên vụ · READY

Bao nhiêu vụ được nhiều bài đề cập? **29/1496 vụ có nhiều bài, trong đó 24 vụ có nhiều nguồn. Nhiều bài không đảm bảo nguồn độc lập.**

Nguồn Gold canonical_events, canonical_event_articles, canonical_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm article_key, event_id, article_count, source, decision. Kiểm tra khóa duy nhất, một new_event/vụ và article_count. Phân vị tuyến tính. Thống kê chung lặp trên các ô, actual là số bài từng vụ.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ5.F3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Bản đăng lại còn sót có thể tăng số bài. Cải thiện · Rà soát các vụ nhiều bài cùng nguồn.

- coverage 2/2 · 1496/1496
- correctness 2/2 · Kiểm tra khóa duy nhất, một new_event/vụ và article_count. Phân vị tuyến tính. Thống kê chung lặp trên các ô, actual là số bài từng vụ.
- value 2/2 · 29/1496 vụ có nhiều bài, trong đó 24 vụ có nhiều nguồn. Nhiều bài không đảm bảo nguồn độc lập.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### F4 · Khoảng đưa tin · READY

Các bài cùng vụ cách nhau bao lâu? **Trong 29/29 vụ nhiều bài đủ ngày đăng, 1 vụ vượt 72 giờ. 1467 vụ một bài làm dồn khối lượng vào 0 giờ.**

Nguồn Gold canonical_events, canonical_event_articles, canonical_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm event_id, article_key, published_at, first_published_at, last_published_at, article_count. Đối chiếu min/max thành viên, yêu cầu đủ giờ đăng UTC. Đơn vị giờ. Các tỷ lệ trên số vụ hợp lệ từng nhóm. Phân vị tuyến tính. Độ phủ đầu mục tính trên vụ nhiều bài.

**29/29 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ5.F4.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Không đo recall của matching. Vụ một bài có khoảng bằng 0. Cải thiện · Thu thập nhãn độc lập cho các cặp tin cách xa nhau.

- coverage 2/2 · 29/29
- correctness 2/2 · Đối chiếu min/max thành viên, yêu cầu đủ giờ đăng UTC. Đơn vị giờ. Các tỷ lệ trên số vụ hợp lệ từng nhóm. Phân vị tuyến tính. Độ phủ đầu mục tính trên vụ nhiều bài.
- value 2/2 · Trong 29/29 vụ nhiều bài đủ ngày đăng, 1 vụ vượt 72 giờ. 1467 vụ một bài làm dồn khối lượng vào 0 giờ.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### G1 · Thiếu trường ở hai cấp · READY

Thiếu thông tin gì trong bài và vụ? **Thiếu ngày xảy ra ở 2919/3228 bài và 1287/1496 vụ. Phân tích ngày xảy ra chỉ bao phủ một phần.**

Nguồn Silver catalog + canonical_dashboard_events + canonical_event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm article_key, source, language(s), event_id, incident_date, location_text/full, province, region, district, ward, city, road, vehicles(_involved), (total_)fatalities/injuries. Đếm thiếu ngày xảy ra, địa điểm dưới cấp quốc gia trống, danh sách xe rỗng, thương vong NULL. Tỷ lệ trên records. Một vụ một lần mỗi nguồn.

**3228/3228 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ4.G1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Hai mẫu số riêng. Trường có giá trị vẫn có thể suy luận hoặc sai. Cải thiện · Lưu độ chính xác ngày và bằng chứng từng trường khi tổng hợp.

- coverage 2/2 · 3228/3228
- correctness 2/2 · Đếm thiếu ngày xảy ra, địa điểm dưới cấp quốc gia trống, danh sách xe rỗng, thương vong NULL. Tỷ lệ trên records. Một vụ một lần mỗi nguồn.
- value 2/2 · Thiếu ngày xảy ra ở 2919/3228 bài và 1287/1496 vụ. Phân tích ngày xảy ra chỉ bao phủ một phần.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### G2 · Phân bố nhãn · READY

Tỷ lệ từng nhãn lọc thay đổi ra sao? **Có 155234/236419 bài chưa chắc chắn. 3228 bài xác định tai nạn chỉ là kết quả phân loại hiện tại.**

Nguồn Silver catalog · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm source, language, pub_date, is_duplicate, accident_label. Tỷ lệ tính riêng trong mỗi nhóm sau khử trùng, tháng đăng UTC hoặc unknown.

**236419/236419 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ4.G2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Chưa có nhãn chuẩn độc lập để tính recall. Cải thiện · Kiểm tra thủ công theo nguồn và ngôn ngữ.

- coverage 2/2 · 236419/236419
- correctness 2/2 · Tỷ lệ tính riêng trong mỗi nhóm sau khử trùng, tháng đăng UTC hoặc unknown.
- value 2/2 · Có 155234/236419 bài chưa chắc chắn. 3228 bài xác định tai nạn chỉ là kết quả phân loại hiện tại.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### G3 · Tỷ lệ ghép vụ · READY

Bao nhiêu bài đã được gắn vào vụ? **1533/3228 bài gắn vào vụ, 1695 chờ ghép. 155234 bài chưa rõ nhãn ở bước lọc không thuộc mẫu số matching.**

Nguồn Silver catalog, extracted + Gold canonical_events, canonical_event_articles, canonical_articles, canonical_match_reviews · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm is_duplicate, accident_label, review_reasons, article_key, event_id, decision, status. Mẫu số theo từng bước. Linked = new_event + matched. Pending tách khỏi linked. Extraction đếm bài đủ điều kiện có cờ, không mặc nhiên là pending.

**3228/3228 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ7.G3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Đây là tỷ lệ gắn khóa, không đo độ đúng của quyết định. Cải thiện · Đối chiếu quyết định ghép với mẫu đã gán nhãn.

- coverage 2/2 · 3228/3228
- correctness 2/2 · Mẫu số theo từng bước. Linked = new_event + matched. Pending tách khỏi linked. Extraction đếm bài đủ điều kiện có cờ, không mặc nhiên là pending.
- value 2/2 · 1533/3228 bài gắn vào vụ, 1695 chờ ghép. 155234 bài chưa rõ nhãn ở bước lọc không thuộc mẫu số matching.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### H1 · Tìm từ khóa · READY

Truy vấn song ngữ trả về bao nhiêu bài và vụ? **‘crash’ khớp 1696 bài và 880 vụ. Bài chờ ghép vẫn tìm được theo bài.**

Nguồn Gold canonical events, articles, event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm article_key, title, description, event_id. NFC casefold, tùy chọn bỏ dấu và đ → d. Sắp ID tăng rồi lấy offset, limit.

**3228/3228 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ6.H1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. Cải thiện · Cố định phiên bản chuẩn hóa Unicode và cursor theo snapshot.

- coverage 2/2 · 3228/3228
- correctness 2/2 · NFC casefold, tùy chọn bỏ dấu và đ → d. Sắp ID tăng rồi lấy offset, limit.
- value 2/2 · ‘crash’ khớp 1696 bài và 880 vụ. Bài chờ ghép vẫn tìm được theo bài.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### H2 · Bộ lọc kết hợp · READY

Điều kiện nào thu hẹp tập sự kiện? **11/12 bộ lọc có kết quả. United States giữ 74.7% vụ, cần cả truy vấn rộng.**

Nguồn Gold canonical events, articles, event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm first_published_at, event_id, country, city, vehicles_involved, total_fatalities, total_injuries, article_count, source, language, article_key. [start,end) UTC. NULL tường minh. Ngày đăng đầu giảm, ID tăng, 10 dòng đầu.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ6.H2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. Cải thiện · Cố định phiên bản chuẩn hóa Unicode và cursor theo snapshot.

- coverage 2/2 · 1496/1496
- correctness 2/2 · [start,end) UTC. NULL tường minh. Ngày đăng đầu giảm, ID tăng, 10 dòng đầu.
- value 2/2 · 11/12 bộ lọc có kết quả. United States giữ 74.7% vụ, cần cả truy vấn rộng.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### H3 · Chi tiết sự kiện · READY

Có truy vết được tới từng bài không? **Vụ nhiều bài nhất có 5 bài từ 4 nguồn. Đếm bài thay vụ sẽ làm lệch chỉ số.**

Nguồn Gold canonical events, articles, event_articles · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm events.*, article_key, source, url, title, published_at, decision, extraction_payload. Đối chiếu mọi số đếm. Chi tiết cục bộ theo article_key, verified NULL là chưa rõ.

**1496/1496 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ5.H3.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Trong snapshot đã công bố, không bao gồm toàn văn ngoài Gold. Cải thiện · Cố định phiên bản chuẩn hóa Unicode và cursor theo snapshot.

- coverage 2/2 · 1496/1496
- correctness 2/2 · Đối chiếu mọi số đếm. Chi tiết cục bộ theo article_key, verified NULL là chưa rõ.
- value 2/2 · Vụ nhiều bài nhất có 5 bài từ 4 nguồn. Đếm bài thay vụ sẽ làm lệch chỉ số.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 2/2 · Trừ bản cũ và thêm bản mới theo khóa.

### I1 · Đối chiếu các lớp · PARTIAL

Bao nhiêu bản ghi ở từng bước? **3228 bài tai nạn gồm 1533 bài được gắn vào 1496 vụ và 1695 bài chờ ghép. Bài chờ chưa tạo vụ.**

Nguồn Bronze audit 27/12 + Silver và Gold 01/12 · 20261201_101702_b5297a0d. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm rows, normalized URL, article_key, is_duplicate, accident_label, event_id, pending_reviews. Hai phạm vi độc lập. Chỉ đối chiếu từ Silver sang Gold trong cùng bản công bố.

**238106/238106 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ7.I1.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Không có cùng cohort Bronze để tính tỷ lệ loại từ đầu. Cải thiện · Lưu danh sách tệp Bronze tại thời điểm tạo Silver.

- coverage 2/2 · 238106/238106
- correctness 1/2 · Không có cùng cohort Bronze để tính tỷ lệ loại từ đầu.
- value 2/2 · 3228 bài tai nạn gồm 1533 bài được gắn vào 1496 vụ và 1695 bài chờ ghép. Bài chờ chưa tạo vụ.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.

### I2 · Tải thu thập · PARTIAL

Các đợt thu dồn tải đến mức nào? **312 miền, 367 khoảng 5 phút có tải. Đỉnh 98807 dòng so với trung vị 3267.0 do thu theo đợt gồm cả lịch sử.**

Nguồn Kiểm kê Bronze Phase 0.1 ngày 27/12/2026 · phase_0_1_20261227_112455_UTC+7. Trường cần đối chiếu trong [schema](../phase6/data/manifest.json) và [kiểm kê](../phase6/reports/tables/quality.csv) gồm domain, normalized URL, captured timestamp, publication timestamp, kind. Giờ Việt Nam, tuần từ thứ Hai. Đếm lần thu theo kỳ hoạt động, URL duy nhất theo miền, trễ đăng đến thu hợp lệ theo giờ.

**1472345/1472345 (100.0%)** đủ điều kiện, 0 ngoài phạm vi hoặc thiếu. [Bảng kết quả](../phase6/results/expected_queries/AQ7.I2.json) · [Độ phủ](../phase6/reports/figures/coverage.svg).

Giới hạn · Không suy ra lịch chạy liên tục hay số bài xuất bản từ số dòng thu. Chỉ có mã lượt cho một phần RSS. Cải thiện · Bổ sung run_id và trạng thái từng feed kể cả khi không có bài.

- coverage 2/2 · 1472345/1472345
- correctness 1/2 · Không suy ra lịch chạy liên tục hay số bài xuất bản từ số dòng thu. Chỉ có mã lượt cho một phần RSS.
- value 2/2 · 312 miền, 367 khoảng 5 phút có tải. Đỉnh 98807 dòng so với trung vị 3267.0 do thu theo đợt gồm cả lịch sử.
- replay 2/2 · Đã chạy lại được phép tính hoặc kiểm tra đầu vào theo manifest và SHA-256.
- incremental 1/2 · Tính lại nhóm liên quan khi thành viên hoặc mẫu số đổi.
