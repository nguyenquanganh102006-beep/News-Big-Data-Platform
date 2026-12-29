# Chuẩn kết quả phân tích 2.0

[Danh mục v2](../phase6/v2/queries.json) · [31 SHA-256](../phase6/v2/expected_queries/checksums.json) · [Danh mục v1](../phase6/config/queries.json) · [Lịch sử v1](phase6_1_query_design.md)

## Thay đổi so với bản 1

Bản 2.0 giữ 28 chức năng và ba phép kiểm tra bổ sung. Hai truy vấn AQ2.A5 và AQ8 có ngữ nghĩa mới. 29 truy vấn khác giữ hàng kết quả v1. Mỗi đường dẫn result trong catalog tương đối với thư mục chứa catalog. Bộ đọc kiểm tra SHA-256 trên JSON chuẩn hóa độc lập với khoảng trắng trong tệp. Không sửa kết quả v1. B3 và C7 có trạng thái [DEFERRED](../phase6/v2/deferred.json) ngoài danh mục bắt buộc. Chỉ mở lại khi xác minh được giờ xảy ra, múi giờ và độ chính xác cho B3 hoặc tọa độ hiện trường có bằng chứng cho C7.

## Thời gian

- Thời điểm có múi giờ được chuẩn hóa về UTC. Từ chối timestamp thiếu múi giờ khi chuyển đổi. Bảng cũ giữ chuỗi metadata gốc cho kiểm toán. Không suy diễn timestamp từ chuỗi crawl mơ hồ. Phân biệt ngày xảy ra, giờ đăng đầu, thời gian thu, thời gian xử lý và cập nhật sự kiện.
- Với truy vấn lịch, khoảng [bắt đầu, kết thúc) loại timestamp NULL và từ watermark trở đi. Tuần bắt đầu thứ Hai. Ngày xảy ra thuần lịch giữ nguyên. Chỉ đổi múi giờ khi chia kỳ trên thời điểm tuyệt đối. B1, B2 và phép nhóm chéo của catalog khóa ở UTC. A5 và phần xem trước dashboard mặc định Asia/Ho_Chi_Minh.
- [A5](../phase6/v2/expected_queries/AQ2.A5.json) có 18 hàng, gồm ngày, tuần và tháng, ba chỉ số và hai chế độ. complete so hai kỳ lịch gần nhất đã đóng. elapsed lấy cùng thời lượng UTC tính từ đầu mỗi kỳ, chặn tại độ dài kỳ ngắn hơn. Khi watermark đúng đầu kỳ thì khoảng đã qua rỗng. is_complete chỉ đúng cho complete. observed_days đếm số ngày địa phương thực sự có vụ theo lần đăng đầu. Không suy từ đó ra số ngày crawl đầy đủ.
- Các tổng NULL giữ nguyên nếu không có giá trị hợp lệ. Trả số vụ có dữ liệu, độ phủ từng chỉ số và độ phủ ít nhất một trường thương vong cho từng kỳ. Nếu kỳ trước bằng 0 hoặc thiếu số liệu, phần trăm thay đổi là NULL.

Với watermark ngày 01/12/2026 lúc 10:17:29.756800 UTC, tháng hoàn chỉnh ghi nhận 403 vụ so với 208 ở tháng liền trước theo giờ Việt Nam. Tính cùng khoảng đầu tháng hiện tại chỉ có 24 so với 2. Hai phép tính trả lời hai câu hỏi khác nhau. Chúng mô tả lượng tin được ghi nhận, không đo biến động rủi ro giao thông.

## Tách nguồn cho AQ7

Khóa cả input_type và inputs trước khi gộp số đo. raw đọc dòng nguồn, gold dùng bảng sự kiện, rollup đọc kiểm kê đã tổng hợp, mixed phải có cùng danh sách đầu vào. AQ7.G3 ghép Silver với Gold. AQ7.I1 sử dụng thêm kiểm kê Bronze độc lập theo đợt. AQ7.I2 chỉ tổng hợp các CSV Bronze khóa từ Phase 0.1. Không có phép quét Bronze thô cùng cohort trong bản này. Không coi thời gian đọc I2 là chi phí quét, dựng hay cập nhật kiểm kê gốc. Giữ chi phí lịch sử chưa biết ngoài phép so đồng hạng.

## AQ8 và tính đúng khi ghi

[Kết quả tham chiếu](../phase6/v2/expected_queries/AQ8.json) dùng bản sao thử nghiệm S. Bài và sự kiện phụ có ID cố định, dữ liệu giả chỉ phục vụ thử ghi. Không đưa vào báo cáo nghiệp vụ. Chọn vụ một bài có ID nhỏ nhất và ngày đăng hợp lệ làm đích. Nguồn chỉ đổi các bảng Gold trên bản sao. Không chạy lại NLP hoặc ghi ngược về A2.

1. Chèn một sự kiện có một bài.
2. Thêm bài thứ hai báo cùng số tử vong. Tổng không tăng lần nữa.
3. Sửa số tử vong và bị thương của bài thứ hai.
4. Sửa địa phương.
5. Sửa ngày xảy ra.
6. Gộp vào vụ có sẵn.
7. Tách hai bài về vụ riêng.
8. Gỡ bài thứ hai.
9. Xóa vụ thử cùng bài còn lại. Kiểm lại trạng thái ban đầu.
10. Thêm tin đến muộn có giờ đăng sớm hơn, hiển thị trên hình chiếu tạm.
11. Phát lại đúng khóa và cùng payload. Toàn bộ chỉ số phải khớp bước 10.
12. Thay bằng bản canonical đã hiệu chỉnh trên cùng hình chiếu phục vụ. Không đếm đồng thời hai bản.

Mỗi trạng thái áp dụng [aggregate_members](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/src/events/aggregation.py) cho nhóm thay đổi. Trong [mã kiểm tra](../phase6/v2/updates.py), tính lại toàn bộ số vụ, số bài, liên kết, tổng thương vong, coverage và băm các bảng phân bố theo nguồn, cấp địa phương, ngày xảy ra và ngày đăng đầu. Kiểm tra chi tiết sự kiện bị tác động, khóa bài duy nhất, liên kết không mồ côi và article_count. Đây là thử nghiệm cập nhật hình chiếu, chưa xác nhận logic phân cụm lại của production. Các sửa đổi giả lập không đại diện cho giao dịch thực.

## Kiểm tra

Chạy từ gốc repository trong môi trường Phase 6 với dữ liệu S đã khóa. Thêm tzdata trên máy thiếu cơ sở IANA. Lệnh đầu dùng guard có sẵn. Hai lệnh sau chỉ kiểm tra dữ liệu tổng hợp và fixture nhỏ.

~~~powershell
.venv/Scripts/python.exe -m phase6.v2.build
.venv/Scripts/python.exe -m unittest phase6.tests.test_v2
.venv/Scripts/python.exe -c "from phase6.v2 import catalog, expected; print(sum(bool(expected(k)) for k in catalog()))"
~~~

Đã xác minh đủ 31 bộ tham chiếu, trong đó có 18 hàng A5 và 12 trạng thái AQ8. Bốn kiểm thử bao gồm đầu ngày, đầu tuần, đầu tháng, đầu năm, năm nhuận, timestamp thiếu hoặc sau watermark, mẫu số bằng 0, chống đếm lại khi phát lại và đối chiếu bằng tay trên fixture. Độ đúng từng engine còn phải kiểm tra ở Round 0.
