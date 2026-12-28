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


## Phase 6.2–6.4 · Bản tham chiếu 2.0

[Trạng thái](../docs/phase6_3_benchmark_report.md) · [Thay đổi truy vấn](../docs/phase6_reference_v2.md) · [Tập dữ liệu](../docs/phase6_datasets.md) · [Ứng viên](../docs/phase6_2_technology_design.md) · [Phương pháp](../docs/phase6_3_benchmark_methodology.md) · [Hợp đồng API](../docs/phase6_4_integration_design.md)

Các lệnh dưới đây dùng PowerShell tại thư mục gốc. Dùng các thư viện host đã nêu trên cùng PyYAML, tzdata và các phiên bản trong [requirements](docker/requirements.txt) nếu cần. Dữ liệu và kết quả đo cục bộ lưu ngoài Git ở data_artifacts/phase6. Bản v1 vẫn có thể đọc độc lập.

~~~powershell
$py = '.venv/Scripts/python.exe'
$env:PYTHONUTF8 = '1'
$env:PYTHONPATH = 'src;tests'
& $py -m phase6.v2.build
& $py -m phase6.datasets.builder --size all
& $py -m phase6.benchmark.check_inputs
& $py -m phase6.engines.check_local
& $py -m phase6.benchmark.workloads
& $py -m unittest discover -s phase6/tests
~~~

### Chỉ sau khi Phase 5 hoàn tất

Launcher yêu cầu Docker Desktop Linux, Compose v2, không có container nào khác chạy, dự phòng RAM và đĩa. Dùng phiên mới cho lần đầu. Chuẩn bị image một lần, bỏ qua prepare khi tiếp tục. Từng giai đoạn phải thành công trước khi sang bước sau. Khi có lỗi xem progress.json, JSON, tệp .timeout và host-*.log trong thư mục phiên. Nếu máy tắt đột ngột, kiểm tra riêng dự án a2phase6bench còn sót trước khi dọn thủ công. Không reset Docker. Tái chạy cùng lệnh và cùng mã phiên để bỏ qua checkpoint đã hoàn tất. Dùng --engine AN1 để cô lập bước kiểm tra của một ứng viên khi cần.

~~~powershell
& $py -m phase6.benchmark.launch --session analytics01 --stage prepare
& $py -m phase6.benchmark.launch --session analytics01 --stage correctness
& $py -m phase6.benchmark.launch --session analytics01 --stage pilot
& $py -c "from phase6.benchmark.launch import approval; print(approval())"
~~~

Gửi chủ dự án ma trận, cấu hình, ước lượng sau pilot và mã băm để duyệt. Biến PHASE6_APPROVED phải chứa đúng mã được chủ dự án duyệt. Không tự gán khi chưa duyệt. Tham số này là xác nhận vận hành, không phải chữ ký số.

~~~powershell
& $py -m phase6.benchmark.launch --session analytics01 --stage official --approved $env:PHASE6_APPROVED
& $py -m phase6.benchmark.summary --session analytics01
~~~

Tập XL chưa được cấp phát. Không chạy stress trong phiên này. Báo cáo chưa tính điểm khi thiếu dữ liệu hoặc chưa duyệt trọng số.
