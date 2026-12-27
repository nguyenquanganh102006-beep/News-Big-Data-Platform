# Phase 4 · Database cho Gold

[Thiết kế](../docs/phase4_database_design.md) · [Phương pháp](../docs/phase4_benchmark_methodology.md) · [Trạng thái](../docs/phase4_database_report.md) · [Manifest](manifest.json)

Các lệnh chạy từ gốc repo trên Windows với Docker Desktop Linux, WSL2, cgroup v2, Compose hỗ trợ start_interval, Python của dự án có Polars, psutil và Docker SDK. Cần file Silver trong manifest, metadata dashboard tương ứng, dữ liệu kiểm kê Phase 0.1 và model FastEmbed đã có ở data/models. Không truy cập Kafka, HDFS hay database đang vận hành.

## Trong khi Phase 3 hoạt động

Chỉ kiểm tra nhẹ. Lệnh check chỉ đọc số liệu máy và trạng thái Docker.

```powershell
$py = ".venv/Scripts/python.exe"
& $py -m phase4.launch check
& $py -m phase4.prepare
& $py -m unittest phase4.test_contract phase4.test_matrix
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
