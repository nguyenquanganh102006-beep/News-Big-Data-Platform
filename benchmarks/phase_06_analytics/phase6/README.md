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

3. Đọc [báo cáo khả thi](../reports/phase6_0_feasibility_report.md), [thiết kế](../reports/phase6_1_query_design.md), [catalog](config/queries.json) và [độ phủ](reports/tables/features.csv). inventory.py kiểm tra SHA-256, đọc kho chỉ đọc và kiểm kê. layers, geo, time_kpi, membership, reference tính chỉ số. report.py ghép phần mở đầu feasibility.md đã viết cho bản cố định với các mục sinh từ kết quả. Không dùng phần mở đầu này cho snapshot khác.
4. Kết quả từng chức năng ở results/feasibility, các hàng tương ứng ở results/expected_queries. H3 ghi đầy đủ vào data_artifacts/phase6/detail.json trên máy. Kiểm tra thay đổi so với bản khóa bằng git diff -- phase6/results phase6/config phase6/data. Lệnh validation so từng tệp với chỉ mục cùng phiên, không thay cho so sánh với bản Git đã khóa.

Không chạy benchmark công nghệ trong hai bước này.


## Phase 6.2–6.4 · Protocol v3 và reference 2.0

[Thiết kế](../reports/phase6_2_technology_design.md) · [Phương pháp](../reports/phase6_3_benchmark_methodology.md) · [Checklist](../reports/phase6_3_benchmark_report.md) · [Scoring](../reports/phase6_resources_scoring.md)

Benchmark gồm MongoDB (AN0), Parquet + Polars (AN1), DuckDB (AN2) và ClickHouse (AN3). Vòng tự động gồm 4 lượt B0 và 12 lượt pilot. Vòng chính thức có 120 lượt sau khi duyệt. Trino (AN4) đã rút khỏi benchmark. Giữ adapter và kết quả cũ để đối chiếu, loại AN4 khỏi dự báo và xếp hạng.

Chạy PowerShell ở gốc repository. Trong lúc Phase 5 hoạt động chỉ kiểm mã, cấu hình và fixture nhỏ khi guard cho phép.

~~~powershell
$py = ".venv/Scripts/python.exe"
$env:POLARS_MAX_THREADS = "1"
& $py -m phase6.benchmark.workloads
& $py -m phase6.engines.execution_matrix
& $py -c "from phase6.guard import check,protect; protect(); check(); import unittest; unittest.main(module=None,argv=['test','discover','-s','phase6/tests'])"
~~~

### Tự động chuyển từ Phase 5 sang pilot

Chọn mã phiên mới cho lần tái lập. Giữ nguyên mã đó để tiếp tục nếu bị gián đoạn. Hai cách chạy tự động và thủ công dưới đây là các lựa chọn riêng.

~~~powershell
$id = "analytics-v3-four-example"
& $py -u -m phase6.benchmark.chain --session $id
~~~

Theo dõi [chi tiết Phase 6](../reports/phase6_progress.md) hoặc [tiến độ chung](../../shared/reports/benchmark_progress.md). Khi cần mở lại trình theo dõi, chạy `python scripts/benchmark_progress.py --watch` từ thư mục gốc. Hai file cập nhật mỗi 30 giây khi dữ liệu thay đổi. Tệp `data_artifacts/phase6_chain/progress.md` ghi trạng thái điều phối, log từng bước ở cùng thư mục.

Riêng quá trình tạo L sau khi Phase 5 hoàn tất được phép có RSS tới 2 GiB ở điểm kiểm tra. Tác vụ nhẹ vẫn giới hạn 1 GiB. Chuẩn bị dữ liệu cần 4 GiB RAM trống. Các lượt đo vẫn ghi RAM khả dụng nhưng không chờ theo ngưỡng này. Docker cần tổng dung lượng tối thiểu 6 GiB và hạn mức stack benchmark giữ nguyên 8 CPU và 5 GiB.

Phiên `analytics-v3-02` bỏ ngưỡng RAM trống trước lượt chính thức thứ 11. Tệp `official-lock.json` giữ cấu hình của 10 lượt đầu. `official-no-reserve.json` khóa cấu hình tiếp theo. `host-policy.json` lưu dấu kiểm tra hai khóa và 10 kết quả đã đạt. Việc xếp hạng kiểm tra từng lượt theo đúng khóa, cùng phần cứng và cùng ma trận. Khi so sánh thời gian thực tế cần lưu ý sự khác biệt về thời gian chờ giữa các lượt.

Bộ điều phối kiểm tra mỗi 30 giây, chỉ chuyển bước khi đúng phiên Phase 5 ghi Completed, tiến trình Phase 5 đã thoát, Docker trống và đủ tài nguyên. Tạo rồi kiểm tra lần lượt S, M, L trong tiến trình riêng, kiểm tra adapter cục bộ, chuẩn bị image, chạy correctness, pilot, dự báo và báo cáo. Khi đã có lock.json thì bỏ qua chuẩn bị image. Lỗi thực nghiệm giữ nguyên bằng chứng và dừng để kiểm tra. Tạo tệp `data_artifacts/phase6_chain/STOP` để dừng ở ranh giới bước kế tiếp. Bỏ tệp STOP trước khi tiếp tục. Bộ điều phối không chạy official, stress hay ranking.

### Chạy thủ công sau Phase 5

Dùng phiên mới. Cần Docker Linux cgroup v2, Compose v2, không có container khác, đủ đĩa và RAM. Kiểm manifest sau khi tạo, trước khi khóa phiên. Tùy chọn tạo thêm bộ Gold riêng bằng --axis gold. XL chỉ dành cho stress nếu tài nguyên phù hợp. Khóa gồm danh tính image, nguồn, cấu hình và manifest.

~~~powershell
$id = "analytics-v3-four-example"
& $py -m phase6.datasets.builder --size all --axis e2e
& $py -m phase6.benchmark.check_inputs
& $py -m phase6.engines.check_local
& $py -m phase6.benchmark.launch --session $id --stage prepare
& $py -m phase6.benchmark.launch --session $id --stage correctness
& $py -m phase6.benchmark.launch --session $id --stage pilot
& $py -m phase6.benchmark.pilot --session $id
~~~

Dừng nếu lệnh lỗi. Resume bằng cách chạy lại chính lệnh stage bị gián đoạn cùng mã phiên, bỏ qua prepare. Có thể thêm --engine AN1 để xử lý riêng một ứng viên. Kiểm tra progress.json, từng JSON, tệp timeout và host log trong data_artifacts/phase6/bench/$id. Khi mất điện kiểm tra riêng tài nguyên a2phase6bench trước khi tiếp tục. Không dọn toàn Docker. Không ghi đè lượt đạt hoặc sửa khóa để bỏ qua lỗi.

### Chỉ sau khi chủ dự án duyệt

Phiên `analytics-v3-02` giữ nguyên `lock.json` và các phép đo gốc. Chỉ cặp chữ ký trước và sau khi rút AN4 được phép dùng lại kết quả B0 và pilot. Bộ kiểm tra đối chiếu 16 lượt với bản ghi gốc, dữ liệu, cấu hình và bộ đo tài nguyên, sau đó tạo mã duyệt mới cho bốn cấu hình. Khi chạy chính thức, phiên này dùng `official-lock.json` riêng và yêu cầu cùng phần cứng. Với phiên mới, các vòng vẫn dùng chung một khóa.

Xem forecast-v3.json và kiểm tra bằng chứng pilot. Biến PHASE6_APPROVED chứa mã do chủ dự án xác nhận cho đúng phiên. Mã đối chiếu nội dung, không phải chữ ký số. Không tự cấp mã.

~~~powershell
& $py -m phase6.benchmark.launch --session $id --stage official --approved $env:PHASE6_APPROVED
& $py -m phase6.benchmark.summary --session $id
& $py -m phase6.benchmark.ranking --session $id
~~~

Có thể sinh summary từng phần. Xếp hạng cần đủ bằng chứng. Không đấu nối production.
