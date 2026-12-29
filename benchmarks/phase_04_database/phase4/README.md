# Phase 4 · Database cho Gold

[Thiết kế](../reports/phase4_database_design.md) · [Phương pháp](../reports/phase4_benchmark_methodology.md) · [Trạng thái](../reports/phase4_database_report.md) · [Manifest](manifest.json)

Các lệnh chạy từ gốc repo trên Windows với Docker Desktop Linux, WSL2, cgroup v2, Compose hỗ trợ start_interval, Python của dự án có Polars, psutil và Docker SDK. Cần file Silver trong manifest, metadata dashboard tương ứng, dữ liệu kiểm kê Phase 0.1 và model FastEmbed đã có ở data/models. Không truy cập Kafka, HDFS hay database đang vận hành.

## Tự nối Phase 3 sang Phase 4

Chạy một lần tại gốc repo khi Phase 3 V2 đã khóa cấu hình. Trình giám sát nhận diện PowerShell và container có sẵn. Nếu Phase 3 dừng thiếu lượt, trình giám sát gọi lại measure.ps1 tối đa hai lần để tiếp tục đúng cấu hình. Nếu cần chủ động dừng Phase 3, hãy tạo tệp STOP bên dưới trước.

```powershell
$folder = "data_artifacts/phase4/chain"
New-Item -ItemType Directory -Path $folder -Force | Out-Null
Start-Process -WindowStyle Hidden -PassThru -FilePath .venv/Scripts/python.exe -ArgumentList "-u -m phase4.chain" -RedirectStandardOutput "$folder/chain.log" -RedirectStandardError "$folder/chain.err"
Get-Content "$folder/progress.md" -Encoding utf8
```

Sau khi báo cáo xác nhận đúng 265 khóa và tiến trình Phase 3 kết thúc, trình giám sát đợi đủ tài nguyên. Mỗi phút kiểm tra lại khi thiếu. Tiếp đó tự chuẩn bị Silver, build image, khởi tạo, kiểm tra tính đúng, smoke, pilot, xuất báo cáo và đo chính thức bằng chế độ resume của phiên gold1. Mỗi bước chạy DuckDB, PostgreSQL và MongoDB lần lượt. Khi kết thúc phải có đủ 321 JSON hợp lệ, bao gồm warm-up. Chi tiết từng bước nằm trong thư mục chain. Báo cáo có thư mục riêng theo thời gian trong phase4/reports.

Giữ máy thức và Docker Desktop hoạt động. Trình giám sát chạy cục bộ trong phiên Windows. Sau khi khởi động lại máy, chạy lại lệnh trên. Trình giám sát giữ khóa độc quyền và không tạo thêm engine khi Phase 3 đang chạy. Nếu bước Phase 4 lỗi, xem chain.err và log của bước đó. Không tự bỏ qua lỗi dữ liệu hoặc đổi cấu hình.

Để ngừng tự chuyển bước, tạo tệp `data_artifacts/phase4/chain/STOP`. Tiến trình đang đo vẫn được phép hoàn thành. Gỡ riêng tệp đó trước khi khởi động lại trình giám sát.

## Trong khi Phase 3 hoạt động

Chỉ kiểm tra nhẹ. Lệnh check chỉ đọc số liệu máy và trạng thái Docker.

```powershell
$py = ".venv/Scripts/python.exe"
& $py -m phase4.launch check
& $py -m phase4.prepare
& $py -m unittest phase4.test_contract phase4.test_matrix phase4.test_chain
docker compose -f phase4/docker-compose.yml config --quiet
```

## Sau khi Phase 3 hoàn tất

Đọc kết quả check trước. Lệnh build và các lượt 8 CPU yêu cầu đủ 265 khóa đạt trong checks.csv của Phase 3. Nếu Phase 3 đã kết thúc nhưng chưa xuất báo cáo cuối, hoàn tất báo cáo bên Phase 3 trước. Bộ chạy dừng khi thiếu tài nguyên. Không dừng dịch vụ dùng chung để vượt điều kiện này.

```powershell
$py = ".venv/Scripts/python.exe"
& $py -m phase4.launch check
& $py -m phase4.launch build
if ($LASTEXITCODE) { throw "Build failed" }
$dbs = @("duckdb", "postgres", "mongodb")
foreach ($mode in @("init","correctness","smoke","pilot")) {
    foreach ($db in $dbs) {
        & $py -m phase4.launch $mode $db --session gold1
        if ($LASTEXITCODE) { throw "$mode $db" }
    }
}
& $py -m phase4.report --results phase4/results/gold1/pilot
```

Kiểm tra D0, thời gian, phân phối ứng viên, kế hoạch SQL và áp lực RAM trong pilot. Nếu đổi cấu hình, dùng tên phiên khác và chạy lại pilot. Lệnh đo chính thức kiểm tra có pilot đạt cho từng database.

```powershell
foreach ($db in $dbs) {
    & $py -m phase4.launch official $db --session gold1
    if ($LASTEXITCODE) { throw $db }
}
& $py -m phase4.report --results phase4/results/gold1/official
```

Tiếp tục khi gián đoạn bằng tên database đang dở. Lệnh resume chỉ bỏ qua lượt đã đạt cùng dữ liệu, cấu hình và phần cứng. Lỗi đã ghi vẫn nằm trong báo cáo. Nếu cần một bộ đo sạch sau khi sửa lỗi, tạo phiên khác. Mỗi lần xuất sinh thư mục UTC riêng trong phase4/reports.

```powershell
& $py -m phase4.launch resume postgres --session gold1
& $py -m phase4.report --results phase4/results/gold1
& $py -m phase4.launch cleanup
```

Cleanup mặc định giữ volume. Tùy chọn `--volumes` xóa cả dữ liệu thử và bộ thao tác đã biên dịch của project a2phase4gold. Không dùng khi cần tiếp tục phiên. File thô Silver và mật khẩu sinh cục bộ ở data_artifacts không đưa lên Git.

## Tiếp tục khi tài nguyên biến động

Lệnh `python -m phase4.chain --reuse-images` dành cho máy đã có đủ ba image vừa build và pull cho cùng mã nguồn. Bỏ cờ này khi cần build. Các lệnh init, correctness và smoke dùng tổng 2 CPU và 1 GiB RAM, trong đó máy chủ PostgreSQL hoặc MongoDB dùng 512 MiB. Giữ dự phòng 3 GiB cho máy chủ. Pilot và official vẫn dùng tổng 8 CPU và 5 GiB.

Khi bị chặn bởi tài nguyên, launcher trả mã 75 để bộ điều phối đợi rồi thử lại bước hiện tại. Nếu phát hiện ghi trang mới ra swap hoặc ít nhất 256 trang swap trong một kỳ lấy mẫu, launcher dừng lượt. Container vẫn tắt swap. Các lỗi kiểm chứng và dữ liệu không được bỏ qua. Để chuyển tiếp tới broker, chạy thêm bộ điều phối [Phase 5](../../phase_05_message_broker/phase5/README.md).

### Nối lại khi đã qua pilot

Dùng `python -m phase4.chain --resume-official` khi phiên gold1 đã qua pilot và vẫn còn các image cùng cấu hình. Lệnh kiểm tra kết quả Phase 3, đợi client còn sống kết thúc, rồi đối chiếu 107 khóa kết quả cho mỗi database. Database thiếu lượt sẽ chạy bằng resume. Bằng chứng lỗi vẫn chặn chuyển bước. Khi Docker trên Windows báo ReadTimeout qua named pipe trong bước resume, bộ điều phối kiểm tra lại trạng thái trước khi thử tiếp.

Ngày 28/12/2026 lúc 08:46 giờ Việt Nam, kết nối tới Docker API hết thời gian chờ khi DuckDB đã ghi 82 lượt. Client tiếp tục trong container. Bộ điều phối được nối lại lúc 08:52. Trong khoảng gián đoạn, không có giám sát tài nguyên từ launcher trên Windows. Số liệu trong container được lưu riêng theo từng lượt. Cần lưu ý khoảng trống này khi phân tích các lượt DuckDB trên tập L.
