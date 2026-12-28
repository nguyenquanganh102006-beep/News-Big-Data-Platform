# Phase 7.3 — Đối soát và chạy bù

Lịch tự động là profile `schedule` độc lập. Mốc chạy là 00:00 UTC mỗi ngày. Cửa sổ ghi gồm 72 giờ trước mốc, đọc thêm 24 giờ trước cửa sổ cho L1. Khi dịch vụ khởi động lại, nó tiếp tục từ mốc chưa hoàn tất trong MongoDB. Nếu không có manifest mới, phiên bản xử lý mới hoặc bài cũ chưa đối soát thì bỏ qua. Profile `collector` thu RSS 300 giây/lượt và chỉ bật khi muốn nạp tin thật.

```powershell
docker compose -f infra/phase7/compose.yaml --profile schedule up -d schedule
docker compose -f infra/phase7/compose.yaml --profile schedule run --rm schedule python -m phase7.schedule --once
docker compose -f infra/phase7/compose.yaml --profile schedule run --rm schedule python -m phase7.schedule --backfill 2026-12-01 2026-12-02 --no-enrich
```

Chọn một cách thực thi tại một thời điểm. Lệnh cuối chỉ xử lý ngày 01/12 UTC. Để tái lập trên toàn lịch sử, chọn khoảng từ ngày đầu đến sau ngày cuối, dùng database và thư mục HDFS thử nghiệm độc lập. Giữ các manifest Bronze trong namespace tương ứng. Tránh chạy trực tiếp trên kho chính khi thử nghiệm.

## Quy tắc ghi và phục hồi

- Lưu revision trước khi đọc manifest. Nếu bài được cập nhật sau mốc này và fingerprint khác, dừng ghi bản cũ và đọc lại Bronze ở lần thử tiếp theo. Xung đột trên các bài khác được tính lại trên snapshot mới.
- Với bài chưa qua L1 ngoài cửa sổ, lưu danh sách ngày cần xử lý trước khi chạy. Xét lại ngày có bài muộn và tối đa ba ngày phụ thuộc. L2 dùng `revisit`. Hash đầu vào bao gồm manifest có thể ảnh hưởng trong 72 giờ, kể cả hai ngày nằm ngoài dữ liệu L1.
- Lưu thay đổi liên kết trước và sau trong `revisions.membership_changes`. Khi ChangeSet vượt 8 MiB, chia BSON thành khối, lưu cùng transaction với bản ghi revision và SHA-256. DuckDB kiểm đủ các khối trước khi áp dụng. Từng document nghiệp vụ vẫn chịu giới hạn MongoDB.
- Tách việc khởi động lại theo ngày và xử lý toàn lịch sử khỏi việc chuyển kho đang phục vụ. Chưa triển khai chuyển đổi dữ liệu production.

## Kiểm chứng

```powershell
$env:PYTHONPATH='src;tests'
$uri='mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2'
.venv/Scripts/python.exe -m phase7.check_gold --uri $uri
.venv/Scripts/python.exe -m phase7.check_parity --uri $uri
.venv/Scripts/python.exe -m unittest phase7.test_batch phase7.test_schedule phase7.test_lineage
```

Hai lệnh check dùng database tạm có tên ngẫu nhiên. Bài kiểm tra parity dùng ORC Snappy trong bộ nhớ, MongoDB thật và đối chiếu các cột nghiệp vụ với DuckDB A2. Bỏ qua thời điểm ghi và revision. Đầu vào gồm một bài thường và hai bản tin cùng nội dung. Sau Streaming có 2 bài Gold, 1 sự kiện, 1 liên kết và 1 review. Batch xác định 1 bài trùng, còn 1 bài Gold, 1 sự kiện, 1 liên kết và 0 review. Chạy lại giữ revision 4.

Kiểm thử lineage đối chiếu 14 chuyển trạng thái với A2 trên Silver dựng sẵn, tắt mô hình semantic. Kiểm thử MongoDB xác nhận lịch sử đổi liên kết, replay, đọc lại ChangeSet 17 MB chia ba khối và từ chối khi mất khối thứ hai. Kiểm thử DuckDB thoát tiến trình trước và sau commit xác nhận giữ đúng revision khi mở lại.

## Đối soát trên stack Docker

Scheduler chạy với `--once --no-enrich` đã xử lý 65 ngày lịch sử rồi đối soát cửa sổ kết thúc 00:00 UTC ngày 28/12/2026, nâng revision 1321 lên 1387. Lần gọi thứ hai trả `waiting`, mốc tiếp theo 00:00 UTC ngày 29/12. Còn 192 bài tổng hợp dùng cho thử lỗi trong ngày 28/12, nằm sau cutoff. [Biên nhận và đối chiếu](batch.json).

Các worker dùng chung volume `models` để tránh tải lại mô hình. Nếu đã có cache phù hợp ở máy cục bộ, có thể khởi tạo volume trước khi chạy dịch vụ.

```powershell
docker compose -f infra/phase7/compose.yaml --profile schedule run --rm --no-deps -T -v "$((Resolve-Path data/models/fastembed).Path):/seed:ro" schedule sh -ec 'cp -rn /seed/. /app/data/models/fastembed/'
```
