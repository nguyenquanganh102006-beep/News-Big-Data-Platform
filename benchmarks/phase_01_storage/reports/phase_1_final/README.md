# Tái lập phép xác nhận lưu trữ Phase 1

Chỉ có một cấu hình và hai lượt. Chương trình không gọi crawler, Kafka, pipeline A2 hoặc các runner so sánh trước. Dùng [bộ Phase 0.2](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md) đã xác minh, Python 3.10, Docker Desktop chạy Linux container và [Compose Phase 1](../../infra/phase1/compose.yaml). Bộ đo yêu cầu quyền điều khiển Docker và dùng project riêng a2phase1, không dùng với HDFS thật. Mỗi lượt có một thư mục HDFS ngẫu nhiên dưới /phase1, được xóa khi kết thúc. Các tệp chỉ được gộp và xóa trong namespace thử. Không chạy đồng thời các bộ đo khác.

## Chạy trên thư mục mới

Chạy từ gốc repo. Chuẩn bị đủ bốn tệp JSONL ngoài Git theo hướng dẫn Phase 0.2. Chỉ history và normal được đưa vào phép đo. Giữ cùng máy, phiên bản thư viện, chính sách cache và tải nền nếu tái lập.

~~~powershell
$python = ".venv/Scripts/python.exe"
$env:PYTHONPATH = "src;tests"
& $python -m pip install -e ".[phase02,phase1]"
docker compose -p a2phase1 -f infra/phase1/compose.yaml up -d --scale dn=3
$out = "data_artifacts/phase1_final_reproduction"
& $python -u -m scripts.phase1_final --folder $out
if ($LASTEXITCODE -ne 0) { throw "Giữ kết quả lỗi để điều tra" }
& $python -m scripts.phase1_final_summary --folder $out
~~~

Gọi runner **một lần**. Framework tự thực hiện hai lượt. Không ghi đè khi có pair.json, run1.json hoặc run2.json. Nếu bị ngắt trong lúc thử lỗi, xem trạng thái container và khởi động lại đúng DataNode bị dừng trước khi dọn. Sau khi có đủ kết quả và chắc chắn cụm thử không còn được sử dụng, dọn riêng cluster bằng lệnh dưới đây. Lệnh này xóa mọi block tạm trong container của project thử.

~~~powershell
docker compose -p a2phase1 -f infra/phase1/compose.yaml down
~~~

## Kiểm tra ngoại tuyến

Các lệnh dưới đây đọc bản lưu trong repo, không khởi động Docker và không chạy lại phép đo.

~~~powershell
& $python -m unittest test_phase1_final
& $python -m scripts.phase1_final_summary
~~~

- [Runner](../../scripts/phase1_final.py) dùng [framework](../../../phase_00_data_analysis/scripts/phase02_metrics.py), [schema và codec](../../scripts/phase1_codec.py), [adapter HDFS](../../scripts/phase1_hdfs.py) và chính hàm fetch của [phép thử lỗi](../../scripts/phase1_fault.py). [Mã tổng hợp](../../scripts/phase1_final_summary.py) đọc JSON và tạo bảng lẫn biểu đồ. [Kiểm thử](../../tests/test_phase1_final.py) kiểm tra dữ liệu đã lưu.
- [pair.json](pair.json) giữ hợp đồng Phase 0.2 và kết quả chung. Bộ đếm completed của framework theo dõi 3.211 dòng mới đã ghi Bronze và độ trễ hoàn thành của nhóm tương ứng. processing_s bao gồm ba phép đo lưu trữ tuần tự, xác minh và quan sát tài nguyên. Không dùng articles_per_s của pair để biểu diễn throughput từng tầng. Các số byte thư mục tạm phía client trong pair không phải dung lượng HDFS.
- [run1.json](run1.json) và [run2.json](run2.json) chứa layers.bronze, layers.stream và layers.batch. Đọc history, append, full, window, resources và bronze.compaction. service_s đo thao tác bảo đảm cụm sẵn sàng chung trước hai lượt, không phải thời gian khởi động nguội. Kiểm tra dataset và làm nóng codec ở ngoài đồng hồ xử lý. Mỗi lượt tạo client và namespace mới. Kết quả kiểm tra khi dừng node nằm trong fault, ngoài thời gian tải bình thường.
- history và append tính từ chia nhóm, mã hóa tới khi WebHDFS trả về. MB/s dùng kích thước ORC, dòng/s dùng số dòng đầu vào. Đọc full và window đo từ chọn tệp theo đường dẫn đến hết tải, đối chiếu byte, giải mã và lọc. SHA-256 logic được tính sau mốc đó. list_s đo liệt kê riêng. bytes là byte nội dung tệp nhận thành công, không cộng header HTTP, đọc nội bộ DataNode hay lưu lượng bản sao. Mỗi tệp được tải nguyên vẹn. attempts lưu các lần thử lỗi và địa chỉ đích.
- resources dùng cùng bộ lấy mẫu CPU và RSS của Phase 0.2, chu kỳ 0,2 giây. cluster_memory_start và cluster_memory_end là tổng bộ nhớ Docker tại hai mốc. cluster_disk_* lấy từ blkio, cluster_rx/tx cộng lưu lượng các container, có thể gồm cả truyền bản sao. host_* là số đo toàn máy gồm tải nền, client_* là tiến trình đo. Không cộng các bộ đếm chồng phạm vi. Bộ đếm compaction là một phần của Bronze. Các số đo tài nguyên kết thúc trước khi dừng node để tránh cộng bộ đếm reset.
- [summary.csv](summary.csv) dùng hai cột từng lượt, trung bình và chênh lệch tuyệt đối. MB thập phân bằng 1.000.000 byte. Các trường tốc độ được lấy trung bình từ tỷ số từng lượt. Các giá trị thiếu không được nội suy.
