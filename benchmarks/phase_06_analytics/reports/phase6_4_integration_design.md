# Phase 6.4 · Giao diện phân tích và kế hoạch tích hợp

**IMPLEMENTED ở mức hợp đồng và kiểm thử cục bộ.** Chưa chọn engine, chưa mở cổng HTTP và chưa thay đổi dashboard Streamlit hiện hành.

## Luồng dữ liệu và độ mới

V3 giữ nguyên hợp đồng dataset_version, watermark, coverage, limitations và NULL. MongoDB là nguồn Gold. [ChangeSet](../phase6/synchronization/README.md) truyền các khóa đổi cho AN1–AN3. AN0 và AN4 truy vấn trực tiếp. Reader giữ revision đến khi trả xong, lỗi ghi dở làm lượt thử mất hiệu lực. Mỗi request đi qua AnalyticsService và execute_query trên engine khi hỗ trợ. Lọc, tổng hợp, semi-join và phân trang được thực hiện theo [ma trận thực thi](../phase6/config/query_execution_v3.csv). Các phép chuẩn hóa nghiệp vụ, ghép chi tiết và định dạng API vẫn nằm ở client. Đường đọc bảng còn dùng cho reader tương thích cũ và múi giờ chưa có cột dẫn xuất. Kiểm thử với Polars và DuckDB dùng engine thật trên fixture nhỏ, chưa thay thế kiểm thử stack trên S.

Trễ đồng bộ tính từ commit Gold đến khi truy vấn thấy đúng kết quả. Theo dõi riêng tuổi watermark, khoảng thời gian trả dữ liệu cũ và thời gian refresh. Chưa chốt SLA. Đo trễ, chi phí nguồn và footprint tổng trước khi đề xuất bất kỳ SLA nào.

## Hợp đồng GET

[Kiểu tham số](../phase6/integration/contracts.py) · [Dịch vụ đọc](../phase6/integration/analytics_service.py) · [Ánh xạ Streamlit](../phase6/integration/dashboard_adapter.py)

| Trang | Đường dẫn | Kết quả xem trước |
|---|---|---|
| Tổng quan | /analytics/overview, /analytics/comparison | Số vụ, thương vong đã biết, so kỳ A5 |
| Phân tích thời gian | /analytics/time-series | Số vụ, thương vong, độ phủ theo kỳ |
| Bản đồ và địa lý | /analytics/geography | Số vụ theo nước, tỉnh, bang, thành phố và phương pháp xác định quốc gia |
| Mức độ nghiêm trọng | /analytics/severity | Nhóm E2 có tách trường hợp thiếu số tử vong |
| Nguồn tin | /analytics/sources | Số bài thành viên và vụ duy nhất theo nguồn trong tập đã lọc |
| Tìm kiếm sự kiện | /events/search, /events/{event_id} | Danh sách phân trang hoặc chi tiết có thành viên và bằng chứng |
| Chất lượng dữ liệu | /analytics/data-quality | Số lượng và tỷ lệ thiếu trường Gold |
| Thống kê hệ thống | /analytics/pipeline, /analytics/crawl | Silver và Gold cùng đợt, kiểm kê Bronze tách riêng |

Mỗi phản hồi gồm result, unit, dataset_version, generation, watermark, coverage, known_records, total_records, missing_records, data_semantics và limitations. Coverage NULL khi mẫu số rỗng. Thương vong không rõ được giữ NULL. Phải hiển thị cảnh báo cùng thẻ thống kê. Trang hệ thống không nhận bộ lọc vụ. Đầu ra crawl ghi ID kiểm kê riêng và watermark Gold NULL. Tổng quan dùng known_records là số vụ có ít nhất một trường thương vong. Thống kê kỳ trả thêm độ phủ theo từng kỳ.

Tham số sự kiện gồm start và end dạng YYYY-MM-DD theo khoảng đóng trái, mở phải, timezone IANA, axis reported hoặc occurred, grain day/week/month/quarter/year. Địa phương dùng country, province, region, city. Nguồn và ngôn ngữ phải cùng thỏa trên một thành viên. Vehicle lấy theo danh sách, dùng khóa vehicle. Ngưỡng fatal_min và injury_min là số nguyên không âm. casualty chọn any, missing, positive hoặc confirmed_zero. Tìm kiếm term theo chuỗi con Unicode với tùy chọn fold bỏ dấu. Danh sách sắp theo sort gồm event_id, first_published_at, -first_published_at, -total_fatalities hoặc -total_injuries. Phá hòa bằng event_id tăng. offset từ 0, limit từ 1 đến 200. So sánh mode complete hoặc elapsed theo watermark, không áp dụng start/end tùy ý.

Lớp HTTP sau này cần ép kiểu trước khi gọi dịch vụ, trả 400 cho tham số không hợp lệ, 404 cho sự kiện không có và 409 cho phiên bản đã đổi. Hiện dùng ngoại lệ Python để thử hợp đồng. Không công khai dữ liệu thô qua HTTP.

## Thử cục bộ

Sau khi host đã nạp dữ liệu thật S được xác minh vào engine riêng, gắn manifest đúng thế hệ và dùng dịch vụ trong tiến trình.

~~~python
from phase6.datasets import manifest
from phase6.integration import AnalyticsService, page

service = AnalyticsService(engine, manifest("S"))
cards = page(service, "Tổng quan", country="Vietnam")
rows = service.get("/events/search", language="vi", term="tai nạn", limit=10)
~~~

Đầu vào manifest thuộc trách nhiệm của host đã kiểm tra checksum. Dịch vụ từ chối M, L, dữ liệu ước lượng và synthetic. S cũng có production_allowed=false, chỉ dùng xem trước. Khi thay thế thế hệ, gắn lại manifest tương ứng trước khi mở đọc. Bộ chuyển đổi giữ nguyên cảnh báo và không lưu cache qua hai thế hệ. Việc đọc bảng về client là mô hình kiểm tra hợp đồng, không dùng chi phí của lớp này làm tốc độ native của engine.

Chạy `.venv/Scripts/python.exe -m unittest phase6.tests.test_integration6`. Bốn kiểm thử cục bộ đã đạt với reader giả, bao phủ 11 đường dẫn, lọc đa điều kiện, phân trang, biên thời gian, NULL, cảnh báo, chặn synthetic và phiên bản không khớp. Sau khi được duyệt, chạy lại từng đường dẫn với engine thật trên S, kiểm tra nhiều người đọc trong khi đổi thế hệ, thất bại khi refresh, replay và khôi phục. Chỉ kết nối Streamlit production sau khi xác nhận nguồn Gold, phân quyền, watermark, điều kiện phục hồi và lựa chọn công nghệ.
