# Nạp lịch sử thật vào Phase 7

Xem [tiến độ](historical_backfill_progress.md). Máy chạy cập nhật tệp mỗi 30 giây. GitHub chỉ hiển thị bản tại lần push gần nhất. Thư mục cục bộ `data_artifacts/phase7/historical_backfill/` lưu dữ liệu kiểm kê, trạng thái và checkpoint. Không đưa thư mục này vào Git.

## Đích ghi và khôi phục

Project Docker `a2phase7` dùng MongoDB `phase7_live` và HDFS `/a2_live` cho dữ liệu thật. Luôn truyền `--env-file configs/live.env` để các dịch vụ đọc cùng đích. Không dùng `phase7_gold` hoặc `/a2` cũ vì đã có fixture trong đó. Trước khi nạp, kho mới không có bài, revision 0. Đã sao lưu MongoDB cũ revision 1485 trong `pre-live-1485.gz` và kiểm tra bằng mongorestore --dryRun. Giữ nguyên volume cũ. SHA-256 bản sao là `70765ce71096f7388e4bb71e4a51a4f0504fafd0da374f22564d3fc87735be4b`.

Đã kiểm tra checksum và số dòng của 103 manifest Bronze cũ, lưu bằng chứng tại `hdfs.jsonl`. Nhóm 1.000 bài RSS và 4 lượt cùng 30 tin thuộc các phép thử trước. 290 bản ghi còn lại là dữ liệu thử. Không tái sử dụng chúng làm đầu vào thật. Trong kho mới, manifest trùng ngày và checksum được đọc lại, không nhập lần hai. Sai checksum, sai đầu vào, sai phiên bản hoặc khác namespace sẽ chặn xử lý.

## Xác nhận ngày đầu

Ngày 27/12/2026 UTC có 15.081 khóa bài. Batch v4 ghi revision 1, kiểm tra lại cùng ngày giữ nguyên revision và số bài. Có 72 bài tai nạn gồm 5 bản trùng, 67 bài vào L2, 18 bài được ghép và 49 chờ duyệt. Streamlit AppTest đọc cùng revision và 18 vụ qua API. Đây là số liệu lúc chạy ngày đầu, có thể thay đổi sau đối soát biên.

Lượt đầu journal tạm vượt bộ nhớ, lượt tiếp theo MongoDB từ chối transaction vì cache 256 MiB. Cả hai lần Gold giữ revision 0. Sau khi điều chỉnh kích thước lô và cache, worker dùng lại Bronze đã kiểm tra SHA-256. FastEmbed có cảnh báo kích thước tệp cache khác metadata. Đã dùng model sẵn có ở chế độ offline. Chưa xác minh chất lượng dự đoán bằng nhãn thủ công.

## Quy trình

- Đọc ORC Snappy trong `data/bronze`, kho `news_history_50k` bên cạnh repo và RSS tiếng Anh đã thu. Các kho lưu trữ cũ vẫn đọc được Parquet. Loại URL khám phá, nguồn không nhận diện, bản ghi thiếu tiêu đề, tài nguyên media và thời gian không hợp lệ. Gộp cùng nguồn và URL chuẩn hóa, ưu tiên có thân bài, mô tả rồi thời điểm ghi nhận mới nhất. Giữ đường dẫn, SHA-256 và vị trí dòng của bản được chọn.
- `inventory.json` ghi số bài duy nhất theo ngày UTC. Có thân bài nghĩa là trường content không rỗng, chưa xác nhận đủ toàn văn. Chạy không tải HTML bổ sung, nên tin ngắn có thể bị bỏ sót hoặc thiếu địa điểm và thương vong.
- Chỉ ghi Bronze ORC Snappy của ngày sắp xử lý. Gọi trực tiếp `schedule.backfill(..., enrich=False)` dùng Batch v4 chính. Quá trình nạp không cần broker. Relay bỏ qua observation có tiền tố `history-v4/` mà không ghi receipt.
- Ngày có dữ liệu mới nhất phải qua kiểm tra Silver, Gold, API, replay và Streamlit AppTest. Sau đó mở rộng 7, 30, 90, 180 ngày có dữ liệu rồi toàn bộ. Mỗi đoạn chạy tăng dần và xét lại ba ngày kế tiếp chịu ảnh hưởng của L1 24 giờ và L2 72 giờ. Không cộng lại số bài của ngày được xét lại.
- Docker có 16 CPU, 7,61 GiB RAM. Một worker tối đa 8 CPU, 4.352 MiB RAM, không dùng swap cho worker. MongoDB dùng tối đa 3 GiB với cache WiredTiger 2 GiB theo live.env. Cấu hình mặc định của các project khác giữ nguyên. Journal tạm của Batch ghi theo lô 256 bài, giữ một transaction Gold cho cả ngày. Nếu giao dịch MongoDB không đủ cache, dừng để kiểm tra thay vì chia nhỏ commit Gold. Xem lỗi bằng `docker logs --tail 25 a2-history-v4` và `status.json`. Kiểm tra `docker inspect a2-history-v4` nếu tiến trình dừng bất thường.

Khi tạo worker, `history_launch` kiểm tra cache tối thiểu 2 GiB trên MongoDB riêng `a2phase7-mongo-1`. Để tránh lỗi 388 khi commit cả ngày, launcher đặt ngưỡng WiredTiger cho dữ liệu chờ ghi (trigger 40%, target 10%) và cập nhật (trigger 35%, target 8%). Cấu hình áp dụng cho cả tiến trình MongoDB đến khi khởi động lại. Nếu đã có cấu hình runtime khác, launcher dừng để tránh ghi đè. Sau khi nạp xong, khởi động lại MongoDB trong thời gian bảo trì để trở về mặc định trước khi chuyển sang trực tuyến.

## Tái lập hoặc tiếp tục

Chạy PowerShell tại gốc repo. Không chạy song song nhiều bản kiểm kê hay nhiều worker. Cần volume model hiện có, Docker Desktop và Python với các phụ thuộc dự án.

```powershell
$env:PYTHONPATH='.;src;tests'
$env:PYTHONUTF8='1'
$c=@('compose','--env-file','configs/live.env','-f','docker-compose.yml','--profile','analytics','--profile','schedule')
docker @c build schedule
docker @c up -d --no-build namenode datanode1 datanode2 datanode3 mongo-init analytics
.venv/Scripts/python -m scripts.backfill.history_inventory
.venv/Scripts/python -m scripts.backfill.history_launch
```

Có thể khởi động history_launch song song với kiểm kê. Chương trình đợi inventory.ready.json và phân vùng mới nhất ghi xong. Kiểm tra SHA-256 của thống kê đã sắp khóa để tiếp tục cùng bộ dữ liệu khi inventory.json hoàn tất. Nếu đã có inventory.json, bỏ bước kiểm kê để giữ nguyên checksum. Nếu kiểm kê bị gián đoạn và nguồn không đổi, dùng `--resume-immutable` để bỏ qua tệp đã ghi nhận. Mặc định script kiểm tra lại checksum. Khi worker dừng, xác định và khắc phục nguyên nhân, giữ container cũ bằng `docker rename a2-history-v4 a2-history-v4-stopped-01` với hậu tố mới rồi chạy lại history_launch. Không xóa status.json hoặc sửa dashboard.ok. Worker đang chờ xác minh Dashboard có thể được kiểm tra lại bằng chính history_launch. Không chạy lại bước nạp sau khi chuyển sang ghi trực tuyến.

Hai terminal riêng cho tiến độ và Dashboard trên máy:
```powershell
.venv/Scripts/python -m scripts.backfill.history_monitor
.venv/Scripts/python -m streamlit run src/news_platform/dashboard/analytics.py --server.address 127.0.0.1 --server.port 18502
```

Relay, scheduler, collector và Flink đều đã dừng từ trước, nên giữ nguyên trạng thái này. Sau khi trạng thái complete và xác nhận dữ liệu, nếu bật luồng trực tuyến hãy dùng cùng live.env, image mới có quy tắc bỏ qua manifest lịch sử và kiểm tra hàng đợi RabbitMQ cũ không có tin thử còn tồn. Không phát lịch sử qua broker. Dashboard đọc trực tiếp Analytics API cổng 18084. Mở http://127.0.0.1:18501 cho Dashboard Docker hoặc http://127.0.0.1:18502 cho Streamlit trên máy. Cổng 8501 thuộc dashboard A2 cũ.

## Worker lịch sử tăng tốc trên máy hiện tại

Container `a2-history-v4` dùng image đã khóa `sha256:81d2c1836febd78e7fe46b75319e37228928f0134aee4ce5f07a559494b3a9e4`, chạy `python -B -u /fast/history_fast.py --database phase7_live --root /a2_live`. Thư mục `scripts/backfill` được gắn chỉ đọc vào `/fast`. Giữ nguyên mount /history, model, network, biến môi trường và checkpoint của worker cũ. Chỉ áp dụng cho image trước refactor có các package phase7 và a2. Trình chạy mặc định và các dịch vụ chính không sử dụng adapter này.

- Worker lịch sử dùng SQLite tạm cho các thao tác từng dòng trong State.ingest. Chỉ payload và fingerprint theo thứ tự article_key được chuyển tiếp. Nhật ký tự hủy khi đóng, không mở database bền vững.
- DuckDB tạm của matching nhận từng lô Arrow 512 dòng trong một giao dịch. Dữ liệu nguồn vẫn lấy theo revision.
- Sau khi pilot đã kiểm tra replay và có `inventory.json`, worker riêng kiểm tra Silver, Gold và biên nhận từng ngày. Nếu ngày không có nhãn tai nạn và không có bài cũ cần rút khỏi matching, worker chỉ đọc catalog và dữ liệu trích xuất liên quan trong cùng snapshot MongoDB.
- Worker đối soát toàn kho qua Analytics sau ngày chạm một trong các mốc 24.000 khóa, 64 ngày, 300 giây hoặc cuối giai đoạn. Các ngày trong `pending_days` đã qua kiểm tra riêng. Chỉ khi số bài, số vụ và revision khớp, nhóm mới vào `verified`. Khi bị ngắt, dùng lại worker và checkpoint để kiểm tra lại nhóm dở dang theo biên nhận cũ.
- Khi đối soát toàn kho qua `/analytics/pipeline`, worker lịch sử chờ tối đa 15 giây để kết nối và 600 giây giữa các lần nhận dữ liệu. Kiểm tra `/health` vẫn giữ giới hạn 15 giây. Nếu worker bị ngắt, giữ nguyên các ngày chờ đối soát và chạy lại từ checkpoint.
- Chạy một bộ theo dõi bằng `python -m scripts.backfill.history_monitor --checkpoint --interval 30`. Thống kê dựa trên nhóm đã xác nhận gần nhất. Revision trực tiếp của API có thể đi trước trong lúc worker xử lý nhóm kế tiếp.
- Khi khôi phục, kiểm tra HDFS đủ ba DataNode, MongoDB và Analytics ở đúng namespace, trạng thái lỗi và dung lượng ổ đĩa. Chỉ chạy một writer. Không chạy cạnh collector, relay, stream, schedule hoặc batch. Khi đã đủ điều kiện, khởi động lại container hiện có bằng `docker start a2-history-v4`. Tránh tạo container từ image khác với checkpoint.
- Worker gốc đã dừng được giữ dưới tên `a2-history-v4-before-bulk`. Nếu cần quay lại, dừng worker nhanh, kiểm tra checkpoint và revision, đổi tên worker nhanh sang tên dự phòng rồi trả tên `a2-history-v4` cho worker gốc trước khi chạy tiếp. Không xóa checkpoint hoặc sửa processing hash.
- Kiểm tra ngoại tuyến bằng `python -m unittest tests.integration.test_history_groups tests.integration.test_history_fast tests.integration.test_history tests.integration.test_batch` trong môi trường đã cài package.

## Hàng đợi Bronze bổ sung năm 2026

Chạy tại gốc repo bằng PowerShell. Giữ tiến trình điều phối trong lúc crawl và xử lý các đợt bổ sung.

```powershell
$env:PYTHONPATH='src;.'
.\.venv\Scripts\python.exe -B -u -m scripts.backfill.supplement_queue
```

- Bộ điều phối đọc các tệp ORC Snappy đã đóng trong `data/bronze/supplement/history_2026/`. Nó dùng quy tắc chuẩn hóa cũ, loại khóa đã có trong `local.sqlite` và các đợt trước. Tệp trung gian theo ngày UTC và checksum của đợt đã đóng vẫn được giữ nguyên trong `data_artifacts/`.
- Theo dõi `data_artifacts/phase7/historical_backfill/supplement/`. Tệp `staging.json` ghi tiến độ quét và xuất. Tệp `queue.json` cho biết trạng thái chờ hoặc chạy. Mỗi thư mục đánh số có `delta.json` ghi số bài mới, số trùng, lý do loại. Khi bắt đầu xử lý sẽ có `status.json` riêng, với tổng catalog bao gồm cả lịch sử đã nhập.
- Worker chỉ bắt đầu sau khi đợt trước xác nhận hoàn tất, thoát thành công và không có writer khác. Worker dùng lại image, tài nguyên và đích của `a2-history-v4`. Giữ container này sau khi hoàn thành. Từng ngày có manifest bổ sung thuộc tiền tố `history-v4/` để relay bỏ qua. Batch xử lý lại ngày có thêm dữ liệu và tối đa ba ngày kế tiếp có dữ liệu. Đối soát tính cả khóa cũ và mới.
- Sau đợt đầu, trong khi crawler còn chạy, gom thêm ít nhất 100.000 dòng đã lưu cho đợt kế tiếp để tránh xử lý lại cả năm cho từng nhóm nhỏ. Khi crawler kết thúc, lấy cả phần còn lại. Dữ liệu mới chưa được tính vào Gold tới khi Batch ghi thành công.
- Khi bị ngắt, kiểm tra `queue.json`, checkpoint và log container tương ứng, ví dụ `docker logs --tail 20 a2-supplement-000001`. Sau khi khắc phục, chạy lại lệnh trên. Giữ nguyên sổ khóa `queue.sqlite`, các thư mục đợt và checkpoint lịch sử.

## Chuyển các bảng cục bộ sang ORC

Dừng các tác vụ đọc và ghi dữ liệu cục bộ trước khi chuyển. Chạy từ thư mục gốc bằng PowerShell với môi trường Python đã cài các phụ thuộc của dự án.

```powershell
$env:PYTHONPATH='src;.'
.\.venv\Scripts\python.exe -B -m scripts.maintenance.migrate_local_orc
Get-ChildItem data -Recurse -File -Filter *.parquet | Measure-Object
```

Trình chuyển đổi giữ nguyên tên và đường dẫn tương đối, đổi phần mở rộng sang `.orc`. Mỗi bảng được đọc lại, kiểm tra Snappy, kiểu và giá trị trước khi chuyển bản gốc vào `data_artifacts/orc_migration/originals/`. Tệp `data_artifacts/orc_migration/manifest.jsonl` lưu đường dẫn nguồn, đích, bản sao, số dòng và SHA-256 hai định dạng. Giữ manifest cùng các sổ SQLite để Batch nhận ra khóa đã xử lý. Khi tiếp tục sau lỗi, kiểm tra log và các tệp tạm trước khi chạy lại. Không khởi động crawler hay Batch khi có hai định dạng của cùng bảng trong `data/`.

Trong bảng cục bộ, các kiểu Arrow mà ORC không biểu diễn trực tiếp được ánh xạ sang kiểu tương thích. Metadata của cột giữ kiểu ban đầu để `read_table` và `read_frame` phục hồi khi đọc. Không đưa trực tiếp tệp cục bộ vào thư mục HDFS. Worker vẫn xuất theo schema của Medallion và ghi manifest HDFS riêng.

Tệp cơ sở dữ liệu DuckDB, checkpoint, báo cáo, model và dữ liệu benchmark có vòng đời riêng. Tệp Parquet trung gian trong `data_artifacts/` của lượt Batch đã đóng được giữ nguyên để khớp checksum. Khi phục hồi một bản cũ, lấy đúng tệp theo trường `backup` và kiểm tra `source_sha256` trước khi dùng.
