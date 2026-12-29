# Tái lập phép thử HDFS dừng một DataNode

Chỉ dùng cụm Docker Compose dành cho Phase 1. Các lệnh dưới đây có quyền dừng và khởi động lại **một** container DataNode thuộc project `a2phase1`. Không dùng cho cụm sản xuất. Không chạy song song với phép đo Phase 1 cũ. Kết quả cũ ở [phase_1](../phase_1) không phải thư mục đích của phép thử này.

## Môi trường và cách chạy

Dùng [môi trường Phase 1](../phase_1/README.md) và [bốn tệp đã khóa Phase 0.2](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md). Các tệp này không chứa trong Git. Từ gốc dự án trên máy Windows với Docker Desktop Linux containers, mở PowerShell. Bộ đo xác minh cả bốn checksum nhưng chỉ nạp history và normal. Không cần khởi động dịch vụ A2 hay tải thêm bài.

~~~powershell
$python = ".venv/Scripts/python.exe"
$env:PYTHONPATH = "src;tests"
& $python -m pip install -e ".[phase02,phase1]"
& $python -m unittest test_phase1_fault
docker compose -p a2phase1 -f infra/phase1/compose.yaml up -d --scale dn=3
$out = "data_artifacts/phase1_fault_reproduction"
& $python -u -m scripts.phase1_fault --folder $out
if ($LASTEXITCODE -ne 0) { throw "Giữ lại log và kiểm tra trạng thái cụm" }
& $python -m scripts.phase1_fault_log --folder $out
& $python -m scripts.phase1_fault_audit --folder $out
& $python -m scripts.phase1_fault_summary --folder $out
~~~

Lấy log NameNode bằng phase1_fault_log trước khi gỡ cụm. Dùng thư mục mới. Runner tự chạy **hai lượt mỗi RF**, thứ tự 1, 2, 3, 2, 3, 1. Tệp hợp lệ đã có sẽ được bỏ qua, tệp lỗi sẽ chặn ghi đè. Nếu chương trình dừng đột ngột, xem victim trong JSON, khôi phục đúng container và kiểm tra đủ ba node. Không chạy thêm lượt để chọn số đẹp. Sau khi lấy xong kết quả, chỉ khi không dùng cụm cho công việc khác, gỡ cluster tạm bằng `docker compose -p a2phase1 -f infra/phase1/compose.yaml down`. Lệnh này xóa các block tạm trong container.

Chỉ để kiểm tra lại bản kết quả đã lưu, dùng `python -m scripts.phase1_fault_audit` và `python -m scripts.phase1_fault_summary` từ môi trường dự án. Hai lệnh này không kết nối Docker.

## Quy trình đo

1. Giữ một NameNode, ba DataNode, tối đa 1 CPU và 640 MiB mỗi container. Ghi 12 tệp Parquet Snappy giữ layout gộp theo đợt. Tệp base có 13.940 dòng. Mười tệp có 300 dòng mỗi tệp và tệp cuối có 211 dòng. Gọi GET_BLOCK_LOCATIONS, xác minh mỗi tệp có một block hoàn chỉnh, các địa chỉ truyền dữ liệu phân biệt và đủ RF trên topology đang sống. So cả 17.151 dòng với SHA-256 logic của Phase 1. Chỉ sau đó chọn node được chuyển hướng khi mở base.
2. Dừng đúng container được chọn, không xóa ổ của nó. Khi Docker stop trả về, mở đồng thời hai nhánh đọc 12 tệp. Một nhánh chỉ thử một lần. Nhánh kia thử thêm tối đa hai lần, đợi 100 ms/lần, thêm các IP:cổng truyền block đã lỗi vào excludeDatanodes. Timeout kết nối 1,5 giây, timeout đọc 20 giây. Không tự theo chuyển hướng HTTP. Chỉ ghi thành công khi NameNode trả 307, DataNode trả 200 và byte khớp, rồi kiểm tra lại hash logic của các dòng đọc được. Hai nhánh dùng các OPEN độc lập, không bắt buộc NameNode chọn cùng replica. So sánh trực tiếp lần đầu và cuối trong nhánh retry để tránh nhầm với khác biệt định tuyến.
3. Dùng tối đa 36 worker chung cho hai nhánh và phép dò 1 byte mỗi tệp. Mỗi vòng dò dùng cùng quy tắc retry, cách nhau tối thiểu 1 giây giữa hai lần bắt đầu, không chồng vòng. Kiểm tra JMX và log cách khoảng 0,5 giây cộng thời gian gọi API. Đợi tập sống khớp đúng hai node còn lại và log removeDeadDatanode khớp địa chỉ vừa tắt. Không lấy thời điểm số node sống giảm làm mốc duy nhất. Ghi thời gian Docker gắn cho log và thời gian Hadoop trong thông điệp. Dùng State.FinishedAt và dấu thời gian log cùng đồng hồ Docker để đo độ trễ phát hiện. Dấu thời gian log có thể muộn hơn thời điểm thay đổi trạng thái nội bộ.
4. Khi có xác nhận, đọc toàn bộ không retry. Chụp bản đồ block rồi quan sát thêm ít nhất 4 giây. Theo dõi số block có ít hơn RF vị trí đang sống và vị trí mới xuất hiện trên hai node còn lại. Kết thúc dò rồi bật lại đúng node vừa dừng. Kiểm tra đăng ký, cập nhật cổng Docker, đọc toàn bộ và kiểm tra số bản sao song song. Không bắt đầu lượt kế tiếp nếu chưa khôi phục đủ. Chỉ dọn namespace ngẫu nhiên của từng lượt thử.
5. Độ trễ đọc là thời gian từ lúc gửi nhóm đến khi nhận và so byte xong, không gồm giải mã và băm logic. registration_s, recovery_s, replication_s cùng tính từ lệnh start, lần lượt tới khi quan sát đủ ba node, nhận đủ nội dung sau bật và thấy đúng RF ở mọi block. recovery_verified_s còn bao gồm giải mã và băm. Nếu đã đọc đủ trong lúc node tắt, thời gian đọc sau bật là kiểm chứng, không cộng vào thời gian gián đoạn.
6. Khoảng quan sát gián đoạn tính từ lúc stop trả về. Lấy thời điểm bắt đầu vòng cuối không đọc đủ và thời điểm kết thúc vòng thành công kế tiếp, xét các vòng dò có retry, nhánh retry, lần đọc sau xác nhận và lần đọc sau phục hồi. Nếu không thấy vòng lỗi, dùng 0 tới lúc quan sát lần đầu thành công, không suy ra có downtime. Có khoảng trống khi bật lại node do cổng động thay đổi. Đây là độ phân giải của phép quan sát, không phải thời gian mất kết nối liên tục chính xác. Không đồng nhất một byte với việc kiểm tra SHA toàn bộ.

## Tệp bằng chứng

- [JSON từng lượt](raw) giữ mốc thời gian, thông tin node, JMX, ảnh chụp block, từng HTTP request, lỗi hoặc timeout, số lần thử, hash và kết quả. Mã HTTP trống khi kết nối không thành công hoặc không có chuyển hướng. HTTP 307 chưa chứng minh truy cập được nội dung.
- [Nhật ký HTTP](attempts.csv) đánh số attempt từ 0. [Vị trí block](placements.csv) dùng IP và cổng truyền dữ liệu 9866, cổng HTTP nội bộ là 9864. [Mốc lỗi](timeline.csv) dùng UTC.
- [CSV tổng hợp](summary.csv) báo trung vị, nhỏ nhất, lớn nhất và độ lệch chuẩn mẫu với mẫu số n−1. Mỗi RF chỉ có hai lượt. Số liệu khuyết được để trống và đếm riêng.
- [Lỗi chuẩn bị](preflight_error.json) được lưu riêng. Trong lúc kiểm tra trước lần tắt đầu tiên, biến đếm block đã ghi đè bản đồ vị trí trong bộ nhớ. Đã sửa tên trường và chạy lại kiểm tra đầu vào trước khi dừng bất kỳ node nào. Không có thao tác thử lỗi nào ở bước này.
