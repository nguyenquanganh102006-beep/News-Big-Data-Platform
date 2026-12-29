# Phase 6.0 · Phân tích nào dùng được trên dữ liệu hiện tại?

> Lưu bản 1 để đối chiếu. Từ Phase 6.2 dùng [chuẩn 2.0](../reports/phase6_reference_v2.md) cho so sánh kỳ, cập nhật và phân loại đầu vào.

**28 chức năng gồm 11 READY và 17 PARTIAL.** Dùng được ngay số vụ đã ghép, truy vết tin và theo dõi chất lượng. Với thương vong và địa lý, cần hiển thị độ phủ cạnh kết quả. Đã loại B3 vì thiếu giờ xảy ra chuẩn hóa và C7 vì thiếu tọa độ hiện trường đã xác minh. Đây là kiểm chứng dữ liệu bằng Python và Polars. Chưa đo hoặc chọn engine.

## Phạm vi và kiểm kê

- [Manifest](data/manifest.json) khóa bản công bố song ngữ 20261201_101702_b5297a0d lúc 10:17 UTC ngày 01/12/2026. Chọn cặp Silver và Gold có mã đợt, băm và khóa bài khớp nhau. Commit phân tích gốc ghi riêng vì bản công bố không ghi commit đã sinh dữ liệu. Không dùng dữ liệu sinh cho Phase 3–4. Đọc DuckDB hiện có ở chế độ chỉ đọc, không cần nhập vào MongoDB.
- Kiểm kê [Bronze Phase 0.1](../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md) ngày 27/12 được tái tổng hợp từ bảng đã khóa. 2.404.214 dòng gồm 931.869 dòng discovery và 1.472.345 lượt thu. Có 1.418.382 URL duy nhất từ 312 miền, gồm 964.167 tiếng Anh và 454.215 tiếng Việt. Bản ghi đầu cuối, loại thu, độ trễ và mốc crawl trong manifest và I2. Không suy tỷ lệ hao hụt từ Bronze tháng 12 sang Silver ngày 01/12.
- Silver có 238.106 khóa thuộc 260 nguồn. Khử 1.687 bài trùng, giữ 203 ứng viên nghi trùng trong 236.419 bài. Bộ lọc xác định 3.228 bài tai nạn, 77.957 bài ngoài phạm vi, 155.234 chưa chắc. Tệp trích xuất có 3.321 dòng gồm 93 dòng tham chiếu ngoài mẫu ghép. Phiên bản trích xuất và cấu hình matching thực tế nằm trong manifest. Đợt cũ dùng bán kính chính 48 giờ, không gán ngược cấu hình A2 hiện nay.
- Gold canonical có 1.533 liên kết và 1.695 bài pending tách biệt. DuckDB kiểm tra độc lập số vụ, tổng hai trường thương vong và số liên kết so với Polars. Số bài từng vụ khớp tập thành viên. Provisional theo manifest có 1.518 vụ, 1.555 liên kết và 1.673 pending. Bản công bố này không có bảng merged riêng. Cơ chế phủ thay đổi trong [serving A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/a2/serving.py) không được áp dụng lại ở đây. Không cộng hai hình chiếu.

## Chất lượng và giới hạn

[Kiểm kê trường](reports/tables/quality.csv) ghi kiểu, NULL, tỷ lệ thiếu kể cả chuỗi rỗng hoặc danh sách rỗng, số giá trị phân biệt có dữ liệu, ba giá trị thường gặp và miền số hoặc thời gian. Dữ liệu văn bản nhạy cảm được băm. Ô invalid hoặc outlier trống nghĩa là chưa có phép kiểm phù hợp. Kiểm tra số âm, số bài dưới một, ngày sai định dạng và thứ tự thời gian. Ngưỡng 1,5 IQR chỉ gắn cờ, không loại tự động. G1 tính trên tập đủ điều kiện, bảng audit extracted gồm cả 93 dòng tham chiếu.

So khớp 3.228 khóa trích xuất và Gold không phát hiện sai khác ở source, language, country, fatalities và injuries. Có cờ trích xuất ở 3.226 bài. Cờ có thể phản ánh thiếu một thuộc tính. Đánh giá này kiểm tra nhất quán nội bộ, chưa có nhãn độc lập để đo recall hoặc độ đúng của từng con số.

Ngày xảy ra lấy từ incident_date. Giờ xảy ra cần time_occurred có bằng chứng. Thời gian công bố tin tính từ published_at của thành viên, thời điểm thu theo metadata từng loại Bronze, thời gian nhập theo ingested_at và cập nhật sự kiện theo updated_at. Mọi mốc có múi giờ quy về UTC. Ngày xảy ra thuần lịch giữ nguyên. Không tính độ trễ xuyên hai cohort. Trong catalog, 238 bài thiếu pub_date. Có {{future}} bài có pub_date sau mốc công bố. Một số mốc Silver kể cả năm 1997 và sau giờ khóa cần kiểm tra lại timezone của nguồn.

## Phát hiện và thứ tự cải thiện

1. Ưu tiên kiểm tra 1.695 bài pending và thu bằng chứng ngày giờ. Chỉ 209 vụ có ngày xảy ra. Tháng 11 có 414 vụ ghi nhận lần đầu, gấp hơn hai lần tháng 10 với 206 vụ. Sự thay đổi độ phủ nguồn và lượng tin có thể tạo chênh lệch này. Không suy ra rủi ro thực tế.
2. Tách giá trị chưa biết khỏi số 0. Tổng 767 tử vong chỉ có cơ sở trên 531 vụ và 850 bị thương trên 353 vụ. Trong 179 vụ biết có người bị thương nhưng chưa biết tử vong, gán 0 sẽ làm sai nhóm E2.
3. Giữ bằng chứng quốc gia theo từng trường. 512 vụ dựa vào văn bản, 539 qua đối chiếu địa danh, 3 theo dòng địa danh và 442 theo nhà xuất bản. Xác minh mã hành chính trước khi geocode. Không gửi địa chỉ ra ngoài.
4. Lưu cohort Bronze và lịch hoạt động nguồn để đo funnel cùng đợt. Lưu độ chính xác thời gian, múi giờ và câu bằng chứng để xử lý 361 vụ có cụm giờ trong bài.

![Tháng ghi nhận](reports/figures/months.svg)
![Tình trạng](reports/figures/A4.svg)
![Mức độ](reports/figures/E2.svg)
![Khoảng đưa tin](reports/figures/F4.svg)
![Quốc gia](reports/figures/C1.svg)
![Thế giới](reports/figures/C4_world.svg)
![Việt Nam](reports/figures/C4_VNM.svg)
![Tâm thành phố](reports/figures/C5_cities.svg)

## Cách đọc và tái lập

[Xem lệnh chạy và kiểm thử](README.md) · [CSV tổng hợp](reports/tables/features.csv) · [Thiết kế truy vấn](../reports/phase6_1_query_design.md).

Mỗi chiều 0–2 điểm. Coverage tính theo tiêu chí đủ điều kiện từng chức năng, 2 nếu đủ hết, 1 nếu có một phần. Correctness đạt 2 khi kiểm được đầy đủ theo hợp đồng, 1 nếu còn giới hạn, 0 nếu thiếu đầu vào bắt buộc. Value đạt 2 khi trả lời được ít nhất một phần câu hỏi. Replay tính cả khả năng tái lập chẩn đoán thiếu dữ liệu. Incremental đánh giá khả năng cập nhật theo khóa hoặc tính lại nhóm, chưa đo chi phí. Điểm chỉ hỗ trợ đọc.

| Chức năng | Trạng thái | Đủ điều kiện | /10 | Kết quả |
|---|---|---:|---:|---|
