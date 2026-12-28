# Tái lập Phase 6.0 và 6.1

Chạy từ gốc repository với Python 3.10. Phiên đã kiểm tra dùng polars 2.0.0, duckdb 1.5.6, pyarrow 25.0.1, geonamescache 3.0.1, psutil 7.2.2 và docker SDK 7.2.0 cho import bộ kiểm tra tài nguyên Phase 4. Không khởi động container.

1. Đối chiếu [manifest](data/manifest.json). Cần ba tệp trong inputs và manifest tại pointer của bản công bố ngày 01/12. Dùng đúng bản lưu cục bộ, không tự lấy snapshot khác. Kiểm kê Bronze dùng các CSV đã có trong docs/benchmark/phase_0_1. Địa giới trong src/config. Tệp gốc và nội dung chi tiết H3 không nằm trên Git.
2. Từ thư mục gốc chạy lệnh dưới đây trong môi trường dự án. Khi thiếu dữ liệu vẫn chạy được hai lệnh kiểm tra cuối bằng kết quả đã commit.

~~~powershell
.venv/Scripts/python.exe -m phase6.run
.venv/Scripts/python.exe -m phase6.validation
.venv/Scripts/python.exe -m unittest discover -s phase6/tests
~~~

Trình chạy giới hạn một CPU, một luồng Polars, hạ ưu tiên CPU và I/O trên Windows. Trước mỗi nhóm đọc trạng thái Phase 5 và kiểm tài nguyên host bằng bộ đếm Phase 4. Khi còn dưới 4 GiB RAM, dưới 4 CPU logic rảnh tương đương, tải đĩa trên 40 MiB/s, còn dưới 10% đĩa hoặc RSS tại điểm kiểm vượt 1 GiB, dừng WAITING_FOR_EXECUTION. Đây là kiểm tra theo thời điểm. Chờ đủ tài nguyên rồi chạy lại lệnh đầu. Không thao tác với broker.

3. Đọc [báo cáo khả thi](../docs/phase6_0_feasibility_report.md), [thiết kế](../docs/phase6_1_query_design.md), [catalog](config/queries.json) và [độ phủ](reports/tables/features.csv). inventory.py kiểm tra SHA-256, đọc kho chỉ đọc và kiểm kê. layers, geo, time_kpi, membership, reference tính chỉ số. report.py ghép phần mở đầu feasibility.md đã viết cho bản cố định với các mục sinh từ kết quả. Không dùng phần mở đầu này cho snapshot khác.
4. Kết quả từng chức năng ở results/feasibility, các hàng tương ứng ở results/expected_queries. H3 ghi đầy đủ vào data_artifacts/phase6/detail.json trên máy. Kiểm tra thay đổi so với bản khóa bằng git diff -- phase6/results phase6/config phase6/data. Lệnh validation so từng tệp với chỉ mục cùng phiên, không thay cho so sánh với bản Git đã khóa.

Không chạy benchmark công nghệ trong hai bước này.
