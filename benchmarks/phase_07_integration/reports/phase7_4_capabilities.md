# Phase 7.4 — Đối chiếu 28 chức năng phân tích

Trong dashboard, chọn **Danh mục 28 chỉ số** rồi chọn mã cần xem. Giao diện giữ tám trang tóm tắt của Phase 6. API dùng `GET /analytics/capability/{ID}`. Các yêu cầu đọc Silver và Gold ghim một phiên bản DuckDB. I2 đọc trực tiếp các tệp Bronze được manifest HDFS công bố và trả `revision: null`.

Nhãn `reference_status` giữ nguyên đánh giá của [Phase 6](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/phase7_0_duckdb_contract.md). 11 chức năng có nhãn READY và 17 chức năng có nhãn PARTIAL. Cần xem độ phủ từng trường cùng các giới hạn trong response khi sử dụng dữ liệu mới.

| Mã | Nội dung | Đối chiếu |
|---|---|---|
| A1, A2, A3, A4 | Số vụ, tử vong, bị thương và phân bố | AQ1, tách NULL và 0 |
| A5 | So sánh ngày, tuần và tháng theo watermark | Lịch Phase 6 V2, cả hai chế độ elapsed và complete |
| B1, B2 | Số vụ và thương vong theo kỳ | AQ2, hai trục ngày, năm mức thời gian, UTC khi kiểm thử |
| B4, B6 | Ngày trong tuần và kỳ nghỉ Việt Nam | AQ2, giới hạn lịch 2026, loại suy quốc gia theo nguồn cho B6 |
| C1, C2, C3 | Quốc gia, địa phương và thương vong | AQ3, phân biệt cấp địa lý và căn cứ quốc gia |
| C4, C5 | Ranh giới hành chính và tâm thành phố | AQ3, so mã bản đồ, số vụ, phần chưa khớp và tọa độ. Giao diện vẽ thế giới và tỉnh Việt Nam cho C4, tâm thành phố cho C5 |
| E2, E4 | Mức độ nghiêm trọng và thương vong mỗi vụ | AQ1, so nhóm, phân vị và phân bố |
| F1, F2, F3, F4 | Nguồn, ngôn ngữ, thành viên và khoảng đưa tin | AQ5, mẫu số riêng theo cấp bài và vụ |
| G1, G2, G3 | Thiếu trường, nhãn và ghép vụ | AQ4 và AQ7, phân biệt bài cần xem xét và bài chờ ghép |
| H1 | Tìm từ khóa | AQ6, sáu trường hợp có dấu, bỏ dấu và phân trang |
| H2 | Lọc kết hợp | AQ6.H2 qua bộ thực thi của POST, đối chiếu 12 bộ lọc cùng SHA-256 danh sách ID. GET trả danh sách Q7 phân trang, có kiểm thử riêng |
| H3 | Tra chi tiết và thành viên theo ID | AQ5.H3, chuẩn hóa giờ ISO của API về datetime trước khi so SHA-256 |
| I1 | Đối chiếu các lớp | AQ7.I1, chín số đếm Silver và Gold. Xem số lần thu Bronze độc lập qua `/analytics/crawl` |
| I2 | Tải và độ trễ thu thập | Kiểm thử ba bản ghi Bronze với URL lặp, lệch ngày UTC và thiếu giờ thu |

## Tái lập

Chạy từ thư mục gốc trong PowerShell.

```powershell
$env:PYTHONPATH = "src;tests"
.venv/Scripts/python.exe -m unittest phase7.test_capabilities phase7.test_analytics
```

Ngày 28/12/2026, 7 kiểm thử đạt trong 25,869 giây. Bộ S đã xác minh của Phase 6 gồm 238.106 dòng catalog, 3.228 bài Gold và 1.496 vụ. Bộ kiểm thử dựng DuckDB tạm và đối chiếu 27 chức năng trên bộ S theo phạm vi của bảng. Máy thiếu `data_artifacts/phase6/datasets/S/manifest.json` sẽ bỏ qua kiểm thử đối chiếu bộ S và AQ8. Không dùng kết quả khi bị bỏ qua làm bằng chứng đối chiếu.

Đã thử khởi tạo giao diện bằng Streamlit AppTest với HTTP giả lập, mở danh mục 28 mã và chọn C4. Kiểm thử này chưa xác nhận hình ảnh bằng trình duyệt. Kiểm thử I2 dùng dữ liệu nhỏ tại chỗ, chưa đo chi phí quét toàn bộ kho HDFS. Chỉ chạy I2 khi người xem chủ động yêu cầu. Không suy tỷ lệ loại bài từ hai tập Bronze và Gold khác thời điểm.

## Xác nhận HTTP sau khởi động lại

Đã tái hiện lỗi tiến trình thoát mã 139 khi truy vấn ngày trong tuần sau khi mở lại DuckDB. Dấu vết cho thấy lỗi tại bước chuyển Arrow sang Polars trong luồng HTTP. Projection hiện đọc từng nhóm tối đa 4.096 dòng thuộc cursor đang ghim, tạo DataFrame có schema cố định. Thử lại các truy vấn B4, B6, C1, F2, F4 và G1 qua HTTP hai vòng trên bản sao đã mở lại đều thành công. Trên stack thật, [28/28 route ở revision 1249](http.json) và [28/28 sau Batch](http_after_batch.json) đều phản hồi thành công. I2 độc lập với revision của DuckDB. Các lần kiểm tra này xác nhận truy cập, không nâng nhãn PARTIAL thành READY.
