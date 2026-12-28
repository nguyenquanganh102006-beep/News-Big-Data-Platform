# Phase 6.2 · Thiết kế và chuẩn bị ứng viên phân tích

## Quyết định cần kiểm chứng

Giả thuyết cần thử là liệu việc thêm một bản sao phục vụ phân tích có bù được chi phí nạp, đồng bộ và vận hành khi dashboard đọc đồng thời. Mốc so sánh là AN0. Chưa có kết quả hiệu năng hay công nghệ được chọn. MongoDB là nguồn Gold theo kiến trúc đã chốt. Phép thử dùng bản xuất khóa S và vùng dữ liệu riêng trong mạng nội bộ Compose. Không truy vấn hoặc sửa kho nghiệp vụ. M và L chỉ dùng cho tải mở rộng.

## Năm phương án

| Ứng viên và đường đọc | Cách tổ chức đã cài đặt | Chi phí và rủi ro phải ghi nhận |
|---|---|---|
| AN0 · MongoDB → Aggregation Pipeline → API | Cơ sở dữ liệu theo phiên bản, document có khóa duy nhất, index thời gian và địa lý, lọc substring bằng $indexOfCP và nhóm bằng $group | Tranh chấp CPU, bộ nhớ và ghi khi Gold cập nhật. Nạp thử gồm tạo collection và index. Dữ liệu nguồn thử nằm trong cùng tiến trình Mongo nhưng tách namespace. |
| AN1 · Snapshot → Parquet → Polars → API | Parquet Zstandard theo bảng, ghi thống kê, LazyFrame, chọn cột và đẩy điều kiện lọc nếu có thể | Phí tạo file, mở file, giải nén và đọc lại. Warm giữ process và cho phép cache hệ điều hành, không giữ sẵn kết quả truy vấn. |
| AN2 · Snapshot → DuckDB → API | Bảng native trong schema riêng, nạp từ Arrow, cursor riêng từng lượt đọc, giới hạn bộ nhớ DuckDB, chiếu cột và GROUP BY SQL | Chi phí CTAS, WAL, checkpoint, tệp tạm, sao chép và tranh chấp khi truy vấn đồng thời. |
| AN3 · Đồng bộ → ClickHouse → API | MergeTree theo phiên bản. ORDER BY nước, ngày đăng, ID cho vụ. Sắp liên kết theo ID vụ và nguồn dữ liệu Silver theo nguồn, tháng. Một database riêng cho mỗi thế hệ | Có thể cùng lúc giữ hai phiên bản. Không phụ thuộc tiến trình merge nền để khử bản ghi cũ. Phải tính cả dung lượng parts, tài nguyên nền và thời gian dọn. |
| AN4 · Trino → MongoDB connector → API | Một node kiêm coordinator và worker, kiểu cột khai báo trong _schema, truy vấn SQL, EXPLAIN để kiểm tra đẩy phép tính xuống connector | Chi phí JVM, giao thức và kết nối mới trên mỗi câu lệnh. Ứng viên này có thêm bản chiếu cùng Mongo. Federation Hive/ORC trên HDFS chờ metastore, kiểm tra tài nguyên và cấu hình liên kết. Chưa có số liệu federation. |

Tất cả đều qua [interface](../phase6/engines/base.py). Các adapter tạo tên vùng thử ngẫu nhiên, kiểm tra số dòng và công bố phiên bản sau khi nạp xong. Khóa đọc giữ đúng một thế hệ suốt truy vấn, kể cả khi có nhiều lần lấy bảng. Sau refresh, vùng cũ tồn tại tới khi độc giả cuối cùng rời đi. Con trỏ hoạt động trong một tiến trình, chưa giải quyết bầu writer giữa nhiều máy. Mọi lần apply_updates hiện thay **toàn bộ** sáu bảng từ ảnh sau cập nhật. Cách này hỗ trợ sửa, xóa, ghép, phát lại mà không cộng trùng. Không dùng thời gian thay toàn bộ để công bố chi phí delta. Chưa có worker CDC mức hàng. Không sử dụng materialized view tổng hợp có sẵn.

## Ánh xạ truy vấn

Cả năm ứng viên có cùng phạm vi thực thi. Xem [catalog v2](../phase6/v2/queries.json), [nhóm tại engine](../phase6/engines/queries.py) và [xử lý tại client](../phase6/benchmark/queries.py).

| Mã | Đường thực thi và phạm vi đo |
|---|---|
| AQ0 | Đọc lại từng bảng qua adapter, kiểm schema, giá trị theo khóa, hash và đối chiếu quan hệ. Cổng correctness, không dùng như KPI tốc độ. |
| AQ1.A1, A2, A3, A4, E2, E4 | Đếm trên khóa sự kiện duy nhất đã kiểm tra, nhóm theo giá trị thương vong tại engine. Client tính phân vị tuyến tính, coverage và phân lớp. |
| AQ2.B1, B2 | Nhóm ngày và cặp chỉ số tại engine, client cuộn lên tuần, tháng, quý, năm. Kỳ benchmark khóa theo UTC. Có cột ngày đăng theo Asia/Ho_Chi_Minh. Ngày xảy ra giữ thuần lịch. |
| AQ3.C1, AQ4.cross | Nhóm quốc gia, nguồn xác định địa lý hoặc ngày và thương vong. Client chuẩn hóa ISO hay mức độ. |
| AQ4.G2, AQ5.F1, F3, AQ7.G3 | Nhóm nguồn, trạng thái, phân bố liên kết, tính tỷ lệ và distinct ở client. Bản chiếu lưu khóa vụ và nguồn của thành viên, cờ review. Phí join khi nạp và refresh nằm trong vòng đời. |
| AQ6.H1 | Chuẩn hóa hai biến thể văn bản khi nạp. Truy vấn chuỗi con tại engine, sắp xếp, khử trùng ID và phân trang ở client. |
| AQ2.A5, B4, B6, AQ3.C2–C5, AQ4.G1, AQ5.F2, F4, H3, AQ6.H2, AQ7.I1 | Hybrid. Lấy các bảng qua adapter, tính tại client. Bao gồm truyền và xử lý trong độ trễ. Không gắn nhãn thông lượng SQL thuần. |
| AQ7.I2 | Đọc cùng bảng kiểm kê Bronze tổng hợp sẵn, không dùng để so tốc độ quét raw. AQ7.I1 tách cohort khác ngày. |
| AQ8 | Ghi các thay đổi thử vào MongoDB riêng, đọc đồng bộ thế hệ, đối chiếu kết quả sau từng thay đổi. Truy vấn đồng thời chỉ nhìn thấy phiên bản đã công bố. |

Trong 15 mã có nhóm/lọc phía engine, phần định dạng và tổng hợp còn lại tại client vẫn tính vào thời gian. 14 mã hybrid hoặc kiểm kê riêng và hai cổng AQ0/AQ8 hoàn tất 31 mã. Chỉ sử dụng EXPLAIN như bằng chứng cho câu lệnh vật lý đã thu, không suy diễn toàn bộ phép tính đều được đẩy xuống. B3 và C7 hoãn theo [điều kiện mở lại](../phase6/v2/deferred.json).

## Ngân sách thử

Mỗi ô trong bảng dưới ghi CPU logic và MiB theo [cấu hình](../phase6/config/engines.yaml). Không cấp lại phần bỏ trống cho client ở chế độ isolated.

| Stack | Client gồm API và đồng bộ | Mongo | Dịch vụ riêng | Tổng isolated | Tổng E2E |
|---|---|---|---|---|---|
| AN0 | 4 / 2048 | 4 / 3072 | — | 8 / 5120 | 8 / 5120 |
| AN1 | 6 / 4096 | 2 / 1024 | — | 6 / 4096 | 8 / 5120 |
| AN2 | 6 / 4096 | 2 / 1024 | — | 6 / 4096 | 8 / 5120 |
| AN3 | 4 / 2048 | 2 / 1024 | ClickHouse 2 / 2048 | 6 / 4096 | 8 / 5120 |
| AN4 | 4 / 2048 | 2 / 1024 | Trino 2 / 2048 | 8 / 5120 | 8 / 5120 |

Isolated đo phần truy vấn sau khâu chuẩn bị. AN0 và AN4 vẫn cần Mongo để đọc. E2E gồm chi phí Gold staging, khởi tạo nguồn, đồng bộ, truy vấn và tài nguyên cả stack. Báo riêng chi phí nguồn và tổng giá trị quan sát được, không cộng chồng tài nguyên của cùng container. Với AN0 và AN4, Mongo phục vụ cả vùng staging và vùng truy vấn. Tách dung lượng bằng dbStats. Muốn tách CPU nguồn cần một mốc đo source-only, chưa suy ra được từ CPU chung.

[Compose](../phase6/docker/compose.yaml) dùng mạng nội bộ, không mở cổng host. Client đọc code và tài sản cố định, chỉ ghi trong vùng data_artifacts/phase6 của repository. Phải dùng launcher để khóa phiên, kiểm môi trường, quota tổng và giám sát. Ngân sách trên đã kiểm tra tĩnh, tính khả thi khi có tải phải chờ pilot. Ghi nhận OOM, timeout, lỗi connector, pushdown thiếu hoặc sai kết quả. Không chuyển sang engine khác. Mọi thay đổi về layout, tham số JVM, bộ nhớ, pre-aggregation hoặc index phải có phiên và bằng chứng riêng.

## Bằng chứng correctness hiện tại

- Đã kiểm tra cục bộ, tuần tự, một CPU, trên S với AN1 và AN2. Cả hai khớp AQ0 và 15 mã có nhóm/lọc phía engine. Đã chạy 12 bước AQ8 trên **một vụ thật làm mốc** kèm thay đổi kiểm soát, so kết quả và kiểm tra replay trên cả hai. Đây là kiểm tra mức adapter, chưa xác minh đồng bộ qua Mongo hoặc AQ8 toàn S.
- Bốn kiểm thử offline riêng kiểm ngân sách YAML, đủ ứng viên, chuyển kiểu ngày và danh sách, tính nguyên tử khi refresh, replay và giữ phiên bản khi lỗi. Bộ kiểm soát tài nguyên đã tạm dừng một lần trước bước kiểm AQ8 thu nhỏ AN2 do tải đĩa, tiếp tục sau khi kiểm tra lại.
- AN0, AN3 và AN4 ở trạng thái IMPLEMENTED / WAITING_FOR_EXECUTION. Chưa khởi động container, tải image, chạy benchmark hay xác minh kết quả trên các máy chủ này. Hai ứng viên cục bộ vẫn phải qua toàn bộ Round 0 trước khi được phép đo.
- Lệnh kiểm tra nhẹ khi guard cho phép, từ gốc dự án trong môi trường Python đã cài dependencies.

~~~powershell
.venv/Scripts/python.exe -c "from phase6.guard import protect,check; protect(); check(); import unittest; unittest.main(module='phase6.tests.test_engines')"
.venv/Scripts/python.exe -c "from phase6.guard import protect; protect(); from phase6.engines.check_local import main; main()"
~~~

Không dùng các lệnh trên để công bố số đo hiệu năng. Chưa đánh giá độ tin cậy cơ sở dữ liệu thật, cache lạnh vật lý, hay khả năng chịu lỗi của các mirror trên nhiều máy.
