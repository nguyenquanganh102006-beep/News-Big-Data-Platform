# Phase 6.1 · Thiết kế truy vấn phân tích

> Lưu bản 1 để đối chiếu. Từ Phase 6.2 dùng [chuẩn 2.0](phase6_reference_v2.md) cho so sánh kỳ, cập nhật và phân loại đầu vào.

[Đánh giá 28 chức năng](phase6_0_feasibility_report.md) · [Catalog máy đọc được](../phase6/config/queries.json) · [Kết quả chuẩn](../phase6/results/expected_queries/checksums.json) · [Chạy lại](../phase6/README.md)

## Hợp đồng truy vấn

Mỗi hàng trong [bảng ánh xạ](../phase6/reports/tables/features.csv) có một mã riêng. Trong catalog, mỗi mã có nguồn, trường, tham số, phép tính, quy tắc, kiểu trả về, điều kiện và tệp kết quả cùng tên. 31 mục gồm 28 ánh xạ, kiểm tra đầu vào, một phép nhóm chéo và kịch bản cập nhật. PARTIAL chỉ chạy trên phạm vi đã xác minh và phải trả độ phủ.

| Nhóm | Chức năng | Đầu vào → phép tính → đầu ra chính |
|---|---|---|
| AQ0 | Toàn bộ | Kiểm hash tệp, schema và tập khóa → tổng vụ, bài, liên kết, pending |
| AQ1 | A1–A4, E2, E4 | Canonical → phân lớp loại trừ nhau và thống kê trên số đã biết → tổng, tỷ lệ, trung bình, trung vị, P95 |
| AQ2 | A5, B1, B2, B4, B6 | Tách ngày đăng đầu UTC và ngày xảy ra → gom kỳ, so kỳ, ghép lịch Việt Nam → vụ, thương vong, mẫu số ngày |
| AQ3 | C1–C5 | Chuẩn hóa quốc gia và cấp hành chính → đếm vụ, xếp theo số vụ, tính độ phủ và số ngoài bản đồ |
| AQ4 | G1, G2 và B1 × C1 × E2 | Nguồn × ngôn ngữ hoặc tháng đăng đầu × quốc gia × mức độ → số và tỷ lệ trong từng nhóm |
| AQ5 | F1–F4, H3 | Bài, liên kết, vụ → tra cứu thành viên, đếm nguồn khác nhau, thời gian giữa hai mốc đăng → phân phối và chi tiết |
| AQ6 | H1, H2 | Từ khóa hoặc điều kiện kết hợp → lọc, sắp ổn định, phân trang → ID, tổng khớp, hash |
| AQ7 | G3, I1, I2 | Phân hoạch quyết định matching, kiểm kê riêng từng cohort và tải thu → số lượng từng bước, tần suất, trễ |
| AQ8 | A1, F1, F3, H3 | Thay đổi trên bản sao quan hệ → so số vụ, số thành viên và hash cặp nguồn–vụ trước và sau |

Khóa chính của thống kê vụ là event_id. Phép nối với thành viên chỉ để xác định tập khóa, không cộng số người sau khi nhân dòng. Tỷ lệ theo nguồn được phép giao nhau. Mọi phép lọc nguồn và ngôn ngữ kết hợp cần cùng một bài thỏa cả hai. E2 là quy ước phân tích nội bộ. B6 dùng hai đợt nghỉ công chức tại Việt Nam theo [lịch Chính phủ](https://xaydungchinhsach.chinhphu.vn/de-xuat-phuong-an-nghi-tet-am-lich-nghi-le-quoc-khanh-nam-2026-119251002130522291.htm). Phạm vi quốc gia loại suy đoán theo publisher. Ngày liền kề là nhóm đối chiếu, chưa kiểm soát yếu tố khác.

## Tham số có dữ liệu thực

[Tất cả 12 ca H2](../phase6/results/expected_queries/AQ6.H2.json) dùng mẫu số 1.496. Tỷ lệ dưới đây là tỷ lệ trả về trước phân trang. Giữ cả hai đầu phổ để tránh thiên lệch về tìm một khóa.

| Điều kiện | Vụ | Tỷ lệ |
|---|---:|---:|
| Không lọc | 1.496 | 100% |
| Hoa Kỳ | 1.118 | 74,73% |
| Charleroi tại Hoa Kỳ | 1 | 0,07% |
| 30/11/2026 UTC | 25 | 1,67% |
| 2025–2026 | 1.495 | 99,93% |
| Mã nước không có | 0 | 0% |
| Thiếu số bị thương | 1.143 | 76,40% |
| Nhiều bài | 29 | 1,94% |
| Việt Nam, tuoitre, vi | 20 | 1,34% |
| Có ô tô trong danh sách | 665 | 44,45% |
| Ít nhất một tử vong | 516 | 34,49% |
| Từ 2026, en, có tử vong | 383 | 25,60% |

H1 tìm chuỗi con trong tiêu đề và mô tả Gold bằng NFC và casefold, bỏ dấu là tùy chọn. [Kết quả](../phase6/results/expected_queries/AQ6.H1.json) tách bài và vụ, có trang thứ hai. H2 dùng khoảng đóng trái mở phải, xếp theo thời điểm đăng đầu giảm rồi ID tăng. H3 trả chi tiết tại máy, lưu SHA-256 thay vì đẩy bài và bằng chứng lên Git.

## Cập nhật và tính đúng

[AQ8](../phase6/results/expected_queries/AQ8.json) là phép thử thay đổi giả định trên khóa thật, không mô tả lịch sử giao dịch. Giữ lại vụ thứ hai theo thứ tự ID để bắt đầu với 1.495 vụ. Chèn lại thành 1.496, sửa nguồn của một bài, nhập hai vụ còn 1.495, chuyển một bài sang vụ tách ra thành 1.496 rồi xóa vụ vừa tách. Sau mỗi bước kiểm tra duy nhất article_key, hash danh sách (event_id, article_key, source) và tập cặp (source, event_id) đã sắp. Phép thử giới hạn ở quan hệ và nguồn. Cần thêm nhật ký phiên bản để đối chiếu tái tổng hợp thương vong sau ghép. Chưa đo thời gian cập nhật.

[Kiểm thử](../phase6/tests) có mẫu tính tay, trùng khóa, NULL, số 0, Unicode, tên địa danh, mẫu số kỳ, thay đổi thành viên và kiểm tra tổng từ nhiều chiều. DuckDB đọc kho hiện có và tính độc lập tổng vụ, liên kết, tử vong và bị thương. [Polars](../phase6/run.py) tính kết quả tham chiếu. Hai lần chạy trên snapshot cho cùng 31 hash.

Trước khi so sánh, chuyển timestamp về UTC, chuỗi ngày YYYY-MM-DD, giữ nguyên NULL và kiểu. Quy ước JSON dùng int, float, str, bool, list, dict và NoneType. [Comparator](../phase6/validation.py) yêu cầu cùng schema, số hàng và bội số hàng, số nguyên đúng tuyệt đối, số thực sai số tuyệt đối hoặc tương đối tối đa 1e-9. Nhóm không thứ tự so theo tập có lặp sau sắp khóa. Giữ thứ tự trong trang và truyền ordered=True cho AQ8. SHA-256 dùng JSON UTF-8 gọn, tên khóa tăng, thứ tự xuất cố định. Dùng comparator cho sai khác làm tròn được phép.

## Đề xuất dữ liệu tương lai

| Cỡ | Vụ và liên kết dự kiến | Phạm vi và đọc đồng thời đề xuất |
|---|---|---|
| S | 1.496 vụ, 1.533 liên kết | Bản thật hiện tại, 3.228 bài Gold, 238.106 Silver, Bronze riêng 1.418.382 URL. Một người đọc |
| M | Khoảng 5.000 vụ, 5.100 liên kết nếu phân phối ổn định | Tích lũy thêm các kỳ liên tục, giữ toàn bộ Silver và Bronze cùng cohort, 1 và 4 người đọc |
| L | Khoảng 15.000 vụ, 15.400 liên kết theo tỷ lệ hiện tại | Nhiều đợt và thay đổi thành viên, 1, 4 và 8 người đọc. Chỉ tăng khi còn tài nguyên |

M và L là ngưỡng thiết kế để kiểm tra khoảng 3 và 10 lần số vụ. Tháng 10 có 206, tháng 11 có 414 vụ ghi nhận đầu tiên. Chênh lệch lớn và backfill khiến dự báo tuyến tính không đáng tin. Chưa có khóa cohort xuyên Bronze nên không ngoại suy số vụ từ tổng URL. Ghi nhận số bài thực tế từng lớp khi đóng tập. Đo lại selectivity, tỷ lệ vụ một bài, nguồn lớn, tỷ lệ Anh–Việt, quốc gia suy đoán, thiếu thương vong và đuôi dài thời gian đưa tin. Nếu thiếu dữ liệu thật, tách hẳn tập stress, tạo khóa mới theo cụm vụ–bài và phân phối có điều kiện theo nguồn, thời gian và địa lý, không sao chép đồng loạt. Không trộn vào báo cáo nghiệp vụ.

## Chuẩn bị Phase 6.2

Dùng cùng truy vấn trên bốn đường đọc dự kiến gồm MongoDB trực tiếp, snapshot phân tích đã khóa, kho phân tích đồng bộ và truy vấn kết hợp nhiều nguồn. Chốt cùng mốc phiên bản hoặc watermark trước khi kiểm tra kết quả. Với nhiều nguồn phải báo độ lệch phiên bản và tránh đọc trùng. Chưa chọn ứng viên hay gán trọng số.

- Đo latency đầu cuối P50/P95/P99 từng nhóm và tham số, QPS thành công, lỗi, timeout và tỷ lệ đúng. Tách cache lạnh với định nghĩa trạng thái rõ ràng và lượt ấm sau nạp. Tách một người, nhiều người và đọc trong lúc ghi.
- Giữ ngân sách CPU/RAM như nhau, ghi CPU-giây, RSS đỉnh, dung lượng bảng, chỉ mục, bản sao và đĩa tạm. Đo chi phí khởi tạo riêng.
- Freshness là tuổi watermark quan sát được. Trễ đồng bộ tính từ commit Gold đến khi truy vấn nhìn thấy thay đổi. Đo thời gian, CPU và byte cho refresh gia tăng và toàn bộ. So P95 đọc và tốc độ ghi khi chạy riêng với cùng lúc.
- Ghi công sức triển khai, thành phần phải duy trì, sao lưu, phục hồi, xử lý ghi lặp và thay đổi schema. Sai kết quả hoặc lẫn cohort phải được xử lý trước đánh giá hiệu năng.
