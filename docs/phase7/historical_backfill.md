# Nạp lịch sử thật vào Phase 7

Xem [tiến độ](historical_backfill_progress.md). Máy chạy cập nhật tệp mỗi 30 giây. GitHub chỉ hiển thị bản tại lần push gần nhất. Thư mục cục bộ `data_artifacts/phase7/historical_backfill/` lưu dữ liệu kiểm kê, trạng thái và checkpoint. Không đưa thư mục này vào Git.

## Đích ghi và khôi phục

Project Docker `a2phase7` dùng MongoDB `phase7_live` và HDFS `/a2_live` cho dữ liệu thật. Luôn truyền `--env-file infra/phase7/live.env` để các dịch vụ đọc cùng đích. Không dùng `phase7_gold` hoặc `/a2` cũ vì đã có fixture trong đó. Trước khi nạp, kho mới không có bài, revision 0. Đã sao lưu MongoDB cũ revision 1485 trong `pre-live-1485.gz` và kiểm tra bằng mongorestore --dryRun. Giữ nguyên volume cũ. SHA-256 bản sao là `70765ce71096f7388e4bb71e4a51a4f0504fafd0da374f22564d3fc87735be4b`.

Đã kiểm tra checksum và số dòng của 103 manifest Bronze cũ, lưu bằng chứng tại `hdfs.jsonl`. Nhóm 1.000 bài RSS và 4 lượt cùng 30 tin thuộc các phép thử trước. 290 bản ghi còn lại là dữ liệu thử. Không tái sử dụng chúng làm đầu vào thật. Trong kho mới, manifest trùng ngày và checksum được đọc lại, không nhập lần hai. Sai checksum, sai đầu vào, sai phiên bản hoặc khác namespace sẽ chặn xử lý.

## Quy trình

- Đọc Parquet trong data/bronze, kho news_history_50k bên cạnh repo và RSS tiếng Anh đã thu. Loại URL khám phá, nguồn không nhận diện, bản ghi thiếu tiêu đề, tài nguyên media và thời gian không hợp lệ. Gộp cùng nguồn và URL chuẩn hóa, ưu tiên có thân bài, mô tả rồi thời điểm ghi nhận mới nhất. Giữ đường dẫn, SHA-256 và vị trí dòng của bản được chọn. Không chỉnh Parquet gốc.
- `inventory.json` ghi số bài duy nhất theo ngày UTC. Có thân bài nghĩa là trường content không rỗng, chưa xác nhận đủ toàn văn. Chạy không tải HTML bổ sung, nên tin ngắn có thể bị bỏ sót hoặc thiếu địa điểm và thương vong.
- Chỉ ghi Bronze ORC Snappy của ngày sắp xử lý. Gọi trực tiếp `schedule.backfill(..., enrich=False)` dùng Batch v4 chính. Quá trình nạp không cần broker. Relay bỏ qua observation có tiền tố `history-v4/` mà không ghi receipt.
- Ngày có dữ liệu mới nhất phải qua kiểm tra Silver, Gold, API, replay và Streamlit AppTest. Sau đó mở rộng 7, 30, 90, 180 ngày có dữ liệu rồi toàn bộ. Mỗi đoạn chạy tăng dần và xét lại ba ngày kế tiếp chịu ảnh hưởng của L1 24 giờ và L2 72 giờ. Không cộng lại số bài của ngày được xét lại.
- Docker có 16 CPU, 7,61 GiB RAM. Một worker tối đa 8 CPU, 4 GiB RAM, không dùng swap cho worker. Giữ phần còn lại cho HDFS, MongoDB, Analytics và hệ điều hành. Xem lỗi bằng `docker logs --tail 25 a2-history-v4` và `status.json`. Kiểm tra `docker inspect a2-history-v4` nếu tiến trình dừng bất thường.

## Tái lập hoặc tiếp tục

Chạy PowerShell tại gốc repo. Không chạy song song nhiều bản kiểm kê hay nhiều worker. Cần volume model hiện có, Docker Desktop và Python với các phụ thuộc dự án.

```powershell
$env:PYTHONPATH='.;src;tests'
$env:PYTHONUTF8='1'
$c=@('compose','--env-file','infra/phase7/live.env','-f','infra/phase7/compose.yaml','--profile','analytics','--profile','schedule')
docker @c build schedule
docker @c up -d --no-build namenode datanode1 datanode2 datanode3 mongo-init analytics
.venv/Scripts/python -m phase7.history_inventory
.venv/Scripts/python -m phase7.history_launch
```

Nếu đã có inventory.json, bỏ bước kiểm kê để giữ nguyên checksum. Nếu kiểm kê bị gián đoạn và nguồn không đổi, dùng `--resume-immutable` để bỏ qua tệp đã ghi nhận. Mặc định script kiểm tra lại checksum. Khi worker dừng, xác định và khắc phục nguyên nhân, giữ container cũ bằng `docker rename a2-history-v4 a2-history-v4-stopped-01` với hậu tố mới rồi chạy lại history_launch. Không xóa status.json hoặc sửa dashboard.ok. Worker đang chờ xác minh Dashboard có thể được kiểm tra lại bằng chính history_launch. Không chạy lại bước nạp sau khi chuyển sang ghi trực tuyến.

Hai terminal riêng cho tiến độ và Dashboard trên máy:
```powershell
.venv/Scripts/python -m phase7.history_monitor
.venv/Scripts/python -m streamlit run phase7/dashboard.py --server.address 127.0.0.1 --server.port 18502
```

Relay, scheduler, collector và Flink đều đã dừng từ trước, nên giữ nguyên trạng thái này. Sau khi trạng thái complete và xác nhận dữ liệu, nếu bật luồng trực tuyến hãy dùng cùng live.env, image mới có quy tắc bỏ qua manifest lịch sử và kiểm tra hàng đợi RabbitMQ cũ không có tin thử còn tồn. Không phát lịch sử qua broker. Dashboard đọc trực tiếp Analytics API cổng 18084.
