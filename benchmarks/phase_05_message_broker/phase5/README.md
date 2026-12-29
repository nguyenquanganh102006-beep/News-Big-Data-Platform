# Phase 5 · Message Broker

[Thiết kế và dữ liệu](../reports/phase5_broker_design.md) · [Phương pháp](../reports/phase5_benchmark_methodology.md) · [Tiến độ](../reports/phase5_broker_report.md)

Chỉ đo truyền bản tin. Mọi lệnh bên dưới chạy ở thư mục gốc bằng PowerShell. Dùng môi trường Python của dự án có Polars, Docker SDK, PyYAML, psutil và matplotlib cho báo cáo. Client chạy Python 3.11 trong Docker Desktop Linux, cgroup v2, Compose có hỗ trợ `start_interval`. Cần Bronze và kiểm kê gốc tại máy để tái tạo dữ liệu.

## Trong khi Phase 3 hoặc 4 đang chạy

```powershell
$py = ".venv/Scripts/python.exe"
& $py -m phase5.launch check
& $py -m phase5.prepare --size smoke
py -3.11 -m unittest discover phase5/tests
& $py -m unittest phase5.tests.test_report phase5.tests.test_guard
docker compose -f phase5/docker-compose.yml config --quiet
& $py -m phase5.integration
```

Chuẩn bị 100 tin chỉ đọc một phần nhỏ Bronze. Không gọi trực tiếp Compose up, không tự cấp biến môi trường để bỏ qua kiểm tra. `check` đọc trạng thái, xem cả `smoke_blockers` và `official_blockers`. Trình chạy yêu cầu đủ bộ kết quả hợp lệ từ hai phase trước và không còn tiến trình liên quan.

## Chuyển tự động từ Phase 4

Chạy `.venv/Scripts/python.exe -m phase5.chain` một lần trên Windows. Bộ điều phối chỉ đọc trạng thái Phase 4 mỗi 30 giây trong khi chờ. Sau tín hiệu Completed, nó kiểm tra đủ 265 lượt Phase 3 và 321 lượt Phase 4, tài nguyên và tiến trình trước khi chuẩn bị dữ liệu, build nếu cần, chạy phiên msg1 và xuất báo cáo. Không chạy đồng thời lệnh thủ công bên dưới.

Xem `data_artifacts/phase5_chain/progress.md` và log theo từng bước. Tạo `data_artifacts/phase5_chain/STOP` để dừng trước bước kế tiếp. Sau khi khởi động lại Windows, cần chạy lại bộ điều phối nếu còn việc.

Phiên msg1 dừng ở Q0 L do vượt giới hạn nạp. Phiên msg2 chạy lại pilot từ đầu với bộ đệm mới. Dùng `.venv/Scripts/python.exe -m phase5.chain --session msg2 --reuse-images` khi máy đã có đủ image cùng phiên bản. Tên phiên đang theo dõi được ghi vào `data_artifacts/phase5_chain/session.txt`. Không chạy hai bộ điều phối cùng lúc.

## Chạy thủ công sau khi đủ điều kiện

```powershell
$py = ".venv/Scripts/python.exe"
& $py -m phase5.launch prepare --size all
& $py -m phase5.launch build
.\phase5\measure.ps1 -Session msg1 -Python $py
```

Chạy lần lượt sáu cấu hình, mỗi lần một broker. Script thực hiện smoke, pilot, khóa và Q0 trước khi bắt đầu các lượt chính thức. Khi bị gián đoạn, chạy lại cùng lệnh measure với cùng session và image. Để tránh vô tình chọn kết quả có lợi, lượt thất bại đã lưu sẽ chặn chạy lại trên cùng session ngoài pilot. Điều tra lỗi, giữ nguyên hồ sơ, dùng session mới nếu thay đổi cấu hình hay mã. Một lần bị ngắt trước khi lưu JSON có thể tiếp tục từ công việc còn thiếu. Lệnh build chỉ cần khi chưa có image hoặc bắt đầu đợt mới.

## Từng bước cho một cấu hình

Ví dụ độc lập dùng Kafka durable. Các cặp hợp lệ gồm kafka và redis với baseline hoặc durable, redpanda và rabbitmq chỉ dùng durable.

```powershell
$py = ".venv/Scripts/python.exe"
$opts = @("kafka","--profile","durable","--session","demo")
& $py -m phase5.launch init @opts
& $py -m phase5.launch smoke @opts
foreach ($cores in 2,4,6) {
    & $py -m phase5.launch pilot @opts --broker-cpu $cores
    if ($LASTEXITCODE) { throw "Pilot aborted" }
}
$lock = Get-Content phase5/results/demo/kafka-durable/lock.json -Raw | ConvertFrom-Json
$cores = $lock.config.broker_cpu
& $py -m phase5.launch correctness @opts --broker-cpu $cores
& $py -m phase5.launch official @opts --broker-cpu $cores
# Khi bị ngắt
& $py -m phase5.launch resume @opts --broker-cpu $cores
& $py -m phase5.report --session demo
& $py -m phase5.launch cleanup
```

Bản tin nằm tại `data_artifacts/phase5`. Manifest trong `phase5/fixtures`. JSON theo từng lần ở `phase5/results/<session>/<broker>-<profile>`. Báo cáo theo thời điểm tại `phase5/reports/<session>` có attempts.csv, summary.csv, report.md và chín biểu đồ. Giữ tệp gốc, mật khẩu và dữ liệu thô ngoài Git.

Launcher tự dừng project `a2phase5broker` sau mỗi lệnh. Cleanup mặc định giữ volume. Chỉ dùng tùy chọn `--volumes` khi đã kết thúc thí nghiệm và muốn xóa riêng volume Phase 5. Phục hồi lỗi luôn dùng lại volume hiện tại.

Sau khi chốt cả engine lẫn broker, xem [hợp đồng kiểm thử tích hợp](integration.py). Gửi bằng chứng thực của lượt tích hợp cô lập qua `python -m phase5.integration --selection selection.json --proof proof.json`. Trình này chỉ kiểm tra bằng chứng đối với oracle 19 tin của A2.

## Tiếp tục Phase 5 theo từng broker

Cài PyYAML trên host. Khi chỉ mất điện hoặc dừng, dùng lại đúng phiên và image. Nếu có thay đổi cục bộ, dùng phiên đích chưa tồn tại và giữ nguyên hồ sơ cũ. Chỉ chạy một trong hai lệnh tùy trường hợp, sau khi phiên nguồn đã dừng.

~~~powershell
.venv/Scripts/python.exe -m phase5.chain --session msg4 --reuse-images
.venv/Scripts/python.exe -m phase5.chain --session msg5 --carry-from msg4
~~~

Từ msg4, chữ ký v2 bao gồm cấu hình Compose đã giải quyết YAML merge của broker, client, network và volume liên quan, adapter, mã đo chung, image, phần cứng, phiên bản thư viện, dữ liệu và profile. Kafka và Redpanda chia sẻ adapter. Thay riêng dịch vụ RabbitMQ chỉ làm mất hiệu lực RabbitMQ. Đổi workload chung cần đo lại toàn bộ. Khi đổi dữ liệu, image hay máy, dùng phiên trống. Gate đối chiếu môi trường thật trước mỗi phép đo chính thức.

Carry giữ cả thư mục cấu hình tương thích, kể cả các lần lỗi. Không trộn lượt từ nhiều phiên hoặc chọn kết quả có lợi. Q0 chỉ được bỏ qua khi đủ S/M/L đúng cấu hình đã khóa. Lỗi đã ghi ngoài pilot vẫn chặn chạy lại cùng chữ ký. Với lần ngắt chưa ghi JSON, runner tiếp tục công việc còn thiếu.

Riêng lần chuyển v1 sang v2, msg4 dùng 48 lượt chuẩn bị từ msg2 gồm Kafka baseline, Kafka durable và Redpanda durable. Đã kiểm lại chữ ký cũ theo mã trước thay đổi Compose, phần cứng, image, hash các tập và cấu hình YAML hiệu lực. Mỗi bản sao ghi origin gồm phiên, chữ ký và SHA-256 tệp cũ. Không có lượt chính thức nào được chuyển. msg3 chỉ chạy dở và không góp số liệu.
