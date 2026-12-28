# Phase 7.7.5 — Khôi phục Gold khi mất MongoDB

MongoDB phục vụ giao dịch. HDFS lưu bản sao tại một revision đã chốt, gồm
ORC Snappy, manifest, chỉ mục Silver và SHA-256. Đường ghi bài mới không gọi
exporter. Một bản sao khôi phục được tối đa đến revision trong manifest.

## Phép thử thực tế trên HDFS RF2

Ngày 28/12/2026, chạy hai lệnh riêng `--export` và `--verify-restore` trên
project cô lập `a2phase7-bench-fault77`, image `a2phase77-rf2`. Đích kiểm
chứng là database UUID tạm trong cùng replica set. Database này được dọn
sau kiểm tra. Không xóa hay dừng MongoDB nguồn.

| Đối chiếu tại revision 67 | Kết quả |
|---|---|
| BSON của 12 collection, gồm cả metadata | Khớp SHA-256 |
| Catalog, extracted, articles | 67, 7, 7 |
| Events, links, reviews | 2, 5, 2 |
| Chỉ mục Silver | 67 thành viên trong 9 shard |
| Phát lại outbox và so oracle | Đạt, 0 khác biệt nghiệp vụ, 0 khác biệt vật lý |

Manifest tương đối trong root `/a2` của project thử nghiệm

```text
backups/gold/v1/67/07cdb84921d7bd2b2cb7e48f87008fbeb88300e02e6c49ec7789be62d8af1f61.snapshot.json
```

Đây là phép thử restore từ bản sao khi dữ liệu Silver vẫn còn trên HDFS.
Nó chưa mô phỏng mất cả máy, chưa đo thời gian phục hồi kho lịch sử và
chưa chứng minh tự động chuyển hướng traffic. Lịch ngày và nhánh chỉ mục
Silver Batch có kiểm thử riêng bằng fixture trong `phase7/test_backup.py`.

## Cách tái lập

Từ thư mục dự án, dùng đúng biến môi trường của stack đang chạy và image chứa
`phase7.backup`. Thay giá trị project và image theo cụm cần kiểm tra.

```powershell
$env:COMPOSE_PROJECT_NAME = 'a2phase7-bench-fault77'
$env:PHASE7_APPS_IMAGE = 'a2phase77-rf2'
$argsBackup = @('compose','-f','infra/phase7/compose.yaml','--profile','stream','exec','-T','relay','python','-m','phase7.backup')
$snapshot = docker @argsBackup --export | ConvertFrom-Json
if ($LASTEXITCODE -ne 0 -or !$snapshot.manifest) { throw 'Export failed' }
docker @argsBackup --verify-restore $snapshot.manifest --isolated
if ($LASTEXITCODE -ne 0) { throw 'Restore failed' }
```

Khi mất MongoDB, khởi tạo replica set thay thế, cấu hình lại
`PHASE7_MONGO_URI` của tiến trình kiểm chứng và giữ cùng root WebHDFS. Dùng
manifest đã lưu hoặc đọc `backups/gold/v1/daily/YYYY-MM-DD.json` trên HDFS.
Chỉ cần quyền đọc HDFS khi chạy `--verify-restore`. MongoDB đích phải cấp quyền
tạo và dọn database tạm. CLI mặc định dọn database UUID sau khi chạy.
Để giữ bản khôi phục, thêm `--retain-verified` vào lệnh `--verify-restore`
trên image mới. Chỉ khi đạt mọi kiểm tra, CLI mới trả về tên
`restored_database` có thể sử dụng làm `PHASE7_MONGO_DB` trong môi trường cô lập.
Việc đưa bản khôi phục vào phục vụ và phát lại các thay đổi sau snapshot
vẫn cần quy trình vận hành riêng.

## Chính sách lịch và lưu giữ

- Cấu hình một lịch ngoài duy nhất lúc 02:00 UTC mỗi ngày, chạy
  `docker @argsBackup --daily --isolated` sau khi thiết lập biến như trên.
  Lệnh này cần image được build lại với tùy chọn `--daily`. Lịch tắt mặc định
  để không xen vào benchmark. Khi lỗi, chạy lại trong cùng ngày. Marker UTC
  chỉ được ghi sau khi khôi phục thành công. Bỏ qua Gold trống và ngày đã xác minh.
- Giữ toàn bộ bản sao và Silver được tham chiếu trong giai đoạn kiểm chứng.
  Không tự động xóa shard cũ. Theo dõi dung lượng HDFS và thư mục tạm trước
  khi lên lịch vì mỗi lần quét toàn bộ Gold cùng lịch sử outbox.
- Một snapshot session MongoDB cố định revision, ghi BSON tạm rồi mới xuất
  ORC theo lô. Descriptor `*.snapshot.json` được công bố cuối cùng. Các shard
  rời chưa có descriptor không đủ điều kiện restore.
- Chỉ mục `*.silver.json` lưu địa chỉ manifest, ordinal, processing version và
  checksum của từng thành viên được outbox tham chiếu. Hàm
  `phase7.backup.silver_index(storage, manifest)` đọc trực tiếp từ HDFS.
  Restore kiểm lại từng thành viên và đối chiếu oracle, không chạy lại NLP.
  Nếu MongoDB mất trước lần export đầu tiên, sẽ chưa có chỉ mục này.
- Các tệp chứa dữ liệu đầy đủ, cần giới hạn quyền đọc HDFS. RF2 chịu lỗi
  DataNode trong một cụm. Để chịu mất toàn máy cần thêm bản sao ngoài cụm.
