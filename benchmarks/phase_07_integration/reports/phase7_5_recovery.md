# Phase 7.5 — Kiểm chứng phục hồi ngày 28/12/2026

Trên stack Docker thử nghiệm `a2phase7`, mỗi lượt gửi 24 bài tổng hợp, đợi xác nhận từ broker và còn bài chưa commit rồi mới gián đoạn một dịch vụ. Khi khôi phục, kiểm tra tập ID, số revision tăng, hàng đợi, checkpoint mới, từng checksum ORC Bronze và Silver cùng liên kết giữa chúng, trạng thái catalog và hai kho truy vấn. Các bài thử là tin thường. Việc kiểm chứng chuyển sự kiện dùng [fixture L2 riêng](phase7_3_batch_verification.md).

| Dịch vụ bị gián đoạn | Giây tới khi quan sát được commit Gold sau khi yêu cầu bật lại | Giây tới khi quan sát hàng đợi rỗng và checkpoint mới | Đủ ID và lineage |
|---|---:|---:|---:|
| TaskManager | 22,28 | 49,25 | 24/24 |
| RabbitMQ | 20,33 | 40,45 | 24/24 |
| MongoDB | 9,98 | 28,38 | 24/24 |
| NameNode | 55,72 | 89,61 | 24/24 |
| DataNode 1, lần hai | 16,95 | 39,22 | 24/24 |
| Worker Streaming | 27,53 | 37,52 | 24/24 |
| Analytics | 20,25 | 25,63 | 24/24 |

Cả hai cột thời gian đều bắt đầu khi yêu cầu dừng dịch vụ, gồm thời gian dừng, giữ 4 giây, khởi động và thăm dò. Đây là giới hạn trên quan sát được trong từng lượt. Riêng Analytics, Gold vẫn có thể ghi khi API tắt. Xem `rto_all_projected_s` trong [kết quả thô](faults.json). Không mất bài đã xác nhận trong bảy lượt đạt. Một lượt mỗi lỗi chưa đủ để cam kết SLO.

**Lượt DataNode đầu thất bại.** Sau các lần gián đoạn trước đó, job chạm giới hạn 12 lần restart tích lũy. Lệnh kiểm tra hết thời gian khi chờ checkpoint mới của job cũ. Đã khôi phục thủ công từ checkpoint 949, đối chiếu 24 khóa khác nhau và 24 cặp ORC tại revision 1226–1249. Job mới giới hạn 18 lần lỗi trong 3 phút, chờ 5 giây giữa các lần thử. Lượt thứ hai chạy với dữ liệu mới và tự phục hồi. Adapter đọc WebHDFS còn được bổ sung retry loại trừ DataNode lỗi sau các lượt này.

**Khôi phục có trạng thái.** [Checkpoint 1018](stateful.json) có 17.595 byte state, job mới báo RUNNING sau 13,71 giây và tạo checkpoint 1019 sau 16,80 giây. Job dùng thời gian xuất bản ISO 8601 có múi giờ, watermark trễ 5 phút, idle 1 phút và state theo khóa hết hạn sau 4 ngày. Bài đến muộn vẫn đi qua sink. Lịch đối soát dùng trạng thái L1 để nhận biết dữ liệu chưa xử lý.

**Lỗi tài nguyên.** [Hai container riêng](resources.json) có RAM 128 MiB, tmpfs 4 MiB. Tại ranh giới ORC và manifest, lần thứ nhất nhận ENOSPC, lần thứ hai kernel giết worker bằng SIGKILL và bộ đếm OOM tăng một. Cả hai giữ đúng một bài đã công bố, sau hai lần replay đều thấy đúng hai bài. Đây là thử nghiệm writer dùng tmpfs. Chưa kiểm tra mất toàn bộ ổ đĩa của host.

## Tái lập

Chỉ chạy trên stack thử nghiệm rảnh, tắt collector và scheduler. Tên tệp kết quả phải mới. Lệnh có `--execute` thực sự làm gián đoạn dịch vụ trên stack này.

```powershell
$env:PYTHONPATH='src;tests'
docker tag a2phase7-apps a2phase7-apps:verified-candidate
.venv/Scripts/python.exe -m phase7.resource_probe --output data_artifacts/resource-new.json
foreach ($target in 'taskmanager','rabbitmq','mongo','namenode','datanode1','stream','analytics') {
    .venv/Scripts/python.exe -m phase7.fault_probe --fault $target --rows 24 --isolated --execute --output "data_artifacts/fault-$target-new.json"
    if ($LASTEXITCODE) { throw "Failure in $target" }
}
powershell -ExecutionPolicy Bypass -File infra/phase7/check-restore.ps1 -Execute
.venv/Scripts/python.exe -m phase7.check_reports --output data_artifacts/http-new.json
```

## Dữ liệu đến muộn và lỗi sát thời điểm commit

Hai lượt [kiểm tra bài đến muộn](late.json) và [schema ngoài hợp đồng](schema.json) đều giữ bài chậm hai giờ, đánh dấu late và chỉ tăng hai revision cho hai bài hợp lệ. Payload phiên bản 999 bị cách ly, đối chiếu SHA-256 với bản lưu HDFS thành công.

[Tiến trình Batch bị ngắt](batch_crash.json) với mã 79 sau ghi Silver nhưng trước commit Gold giữ revision 0. Ngắt sau commit giữ revision 1. Chạy lại mất 0,044 giây và vẫn ở revision 1. Đây là thời gian phát lại một ngày thử nghiệm. [Lịch sử checkpoint](checkpoints.json) ghi nhận cả những lần thất bại trong lúc thử lỗi.

Chỉ chạy trên stack thử nghiệm đã khởi động và có hàng đợi trống.

```powershell
.venv/Scripts/python.exe -m phase7.check_late --isolated --output data_artifacts/late-new.json
docker compose -f infra/phase7/compose.yaml --profile schedule run --rm --no-deps -T schedule python -m phase7.check_batch_crash --isolated
```
