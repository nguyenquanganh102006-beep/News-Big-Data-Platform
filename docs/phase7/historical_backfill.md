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
- Docker có 16 CPU, 7,61 GiB RAM. Một worker tối đa 8 CPU, 4.352 MiB RAM, không dùng swap cho worker. MongoDB dùng tối đa 3 GiB với cache WiredTiger 2 GiB theo live.env. Cấu hình mặc định của các project khác giữ nguyên. Batch giữ một transaction Gold cho cả ngày. Nếu giao dịch MongoDB không đủ cache, dừng để kiểm tra thay vì chia nhỏ commit Gold. Xem lỗi bằng `docker logs --tail 25 a2-history-v4` và `status.json`. Kiểm tra `docker inspect a2-history-v4` nếu tiến trình dừng bất thường.

Khi tạo worker, `history_launch` kiểm tra cache tối thiểu 2 GiB trên MongoDB riêng `a2phase7-mongo-1`. Để tránh lỗi 388 khi commit cả ngày, launcher đặt ngưỡng WiredTiger cho dữ liệu chờ ghi (trigger 40%, target 10%) và cập nhật (trigger 35%, target 8%). Cấu hình áp dụng cho cả tiến trình MongoDB đến khi khởi động lại. Nếu đã có cấu hình runtime khác, launcher dừng để tránh ghi đè. Sau khi nạp xong, khởi động lại MongoDB trong thời gian bảo trì để trở về mặc định trước khi chuyển sang trực tuyến.

## Tái lập hoặc tiếp tục với MongoDB

Worker lịch sử và worker bổ sung chạy mã trong cùng image với Analytics. Batch chuẩn hóa và ghép vụ trong bộ nhớ, lấy snapshot từ MongoDB và chỉ ghi thay đổi khi revision khớp. Trên máy chủ, hai sổ SQLite `local.sqlite` và `queue.sqlite` vẫn lưu kiểm kê tệp và khóa chống nhập trùng. Chúng nằm ngoài luồng tính toán của worker.

Worker của image cũ có chữ ký xử lý khác. Giữ nguyên checkpoint, thư mục dữ liệu và các container đã dừng. Không sửa `processing`, `inventory_sha256` hoặc `dashboard.ok` để ép chạy tiếp. Launcher kiểm tra chữ ký trong image trước khi khởi động worker. Khi thay đổi phiên bản, dùng profile `mongo` để tính lại từ Bronze trong MongoDB `phase7_live_mongo`, HDFS `/a2_live_mongo` và thư mục riêng `data_artifacts/phase7/historical_backfill_mongo/`. Cách này giữ nguyên lượt cũ và cần thêm dung lượng lưu trữ. Đối chiếu kết quả trước khi chuyển các dịch vụ đọc sang đích mới.

Chạy PowerShell tại gốc repo khi muốn nạp lại. Dừng mọi writer, kể cả bộ điều phối bổ sung cũ. Không chạy cùng lúc hai lượt khác profile trên cùng bộ dịch vụ. Các lệnh Compose dưới đây thay đổi đích của Analytics đang phục vụ trên máy.

```powershell
$env:PYTHONPATH='.;src;tests'
$env:PYTHONUTF8='1'
$env:PHASE7_HISTORY_PROFILE='mongo'
$env:PHASE7_MONGO_DB='phase7_live_mongo'
$env:PHASE7_HDFS_ROOT='/a2_live_mongo'
$c=@('compose','--env-file','configs/live.env','-f','docker-compose.yml','--profile','analytics','--profile','schedule')
docker @c build schedule
docker @c up -d --no-build namenode datanode1 datanode2 datanode3 mongo-init analytics
.venv/Scripts/python -m scripts.backfill.history_inventory
.venv/Scripts/python -m scripts.backfill.history_launch
```

Chạy các lệnh theo dõi và điều phối dưới đây trong cùng môi trường. Nếu dùng terminal khác, đặt lại các biến môi trường như trên. Profile `mongo` dùng container `a2-history-mongo-v4` và lưu tiến độ vào `data_artifacts/phase7/historical_backfill_mongo/progress.md`. Mặc định profile `live` dùng `phase7_live`, `/a2_live` và `a2-history-v4`, chỉ dành cho lượt có checkpoint tương thích hoặc đích trống.

```powershell
.venv/Scripts/python -m scripts.backfill.history_monitor --checkpoint
.venv/Scripts/python -m streamlit run src/news_platform/dashboard/analytics.py --server.address 127.0.0.1 --server.port 18502
```

Nếu kiểm kê bị ngắt và nguồn không đổi, thêm `--resume-immutable` khi chạy `history_inventory`. Khi đã có checkpoint tương thích, chạy lại `history_launch` để tiếp tục cùng image sau khi kiểm tra lỗi và đích đang dùng. Nếu worker đang chờ xác minh Dashboard, lệnh này kiểm tra lại Dashboard. Đầu vào và biên nhận của từng ngày được giữ nguyên. Không bắt đầu nạp lịch sử sau khi đã bật ghi trực tuyến.

## Đối soát và phục hồi

### Chạy toàn bộ lịch sử song song với Streaming live

Chốt các đợt bổ sung bằng `supplement_stage.stage` trước khi chạy. Tác vụ dưới đây lấy toàn bộ tập chính và các đợt đã chốt, gộp theo ngày UTC rồi xử lý theo thứ tự thời gian. MongoDB dùng database `phase7_history_full` và HDFS dùng `/a2_history_full`. Tiến độ nằm trong `data_artifacts/phase7/historical_backfill_mongo/full.json`. Chạy lại cùng đầu vào và đích để tiếp tục từ các ngày đã xác minh.

```powershell
$progress = Join-Path (Get-Location).Path 'data_artifacts/phase7/historical_backfill_mongo'
New-Item -ItemType Directory -Force -Path $progress | Out-Null
docker compose --env-file configs/live.env run -d --no-deps --name a2-history-full -v "${PWD}/data_artifacts/phase7/historical_backfill:/history-input:ro" -v "${progress}:/history-output" -v "${PWD}/scripts/backfill/history_remaining.py:/app/scripts/backfill/history_remaining.py:ro" -e PHASE7_MONGO_DB=phase7_history_full -e PHASE7_HDFS_ROOT=/a2_history_full -e HF_HUB_OFFLINE=1 --entrypoint python batch -m scripts.backfill.history_remaining --all
docker logs --tail 20 a2-history-full
```

Nếu container đã tồn tại và dừng, dùng `docker start a2-history-full` để tiếp tục. Kết quả nằm trong kho lịch sử riêng và cần được đối chiếu trước khi chuyển dashboard sang kho đó.

- Sau khi pilot đã kiểm tra replay và có `inventory.json`, worker riêng kiểm tra Silver, Gold và biên nhận từng ngày. Nếu ngày không có nhãn tai nạn và không có bài cũ cần rút khỏi matching, worker chỉ đọc catalog và dữ liệu trích xuất liên quan trong cùng snapshot MongoDB.
- Worker đối soát toàn kho qua Analytics sau ngày chạm một trong các mốc 24.000 khóa, 64 ngày, 300 giây hoặc cuối giai đoạn. Các ngày trong `pending_days` đã qua kiểm tra riêng. Chỉ khi số bài, số vụ và revision khớp, nhóm mới vào `verified`. Khi bị ngắt, dùng lại worker và checkpoint để kiểm tra lại nhóm dở dang theo biên nhận cũ.
- Khi đối soát toàn kho qua `/analytics/pipeline`, worker lịch sử chờ tối đa 15 giây để kết nối và 600 giây giữa các lần nhận dữ liệu. Kiểm tra `/health` vẫn giữ giới hạn 15 giây. Nếu worker bị ngắt, giữ nguyên các ngày chờ đối soát và chạy lại từ checkpoint.
- Chạy một bộ theo dõi bằng `python -m scripts.backfill.history_monitor --checkpoint --interval 30`. Thống kê dựa trên nhóm đã xác nhận gần nhất. Revision trực tiếp của API có thể đi trước trong lúc worker xử lý nhóm kế tiếp.
- Khi khôi phục, kiểm tra HDFS đủ ba DataNode, MongoDB và Analytics ở đúng namespace, trạng thái lỗi và dung lượng ổ đĩa. Chỉ chạy một writer. Không chạy cạnh collector, relay, stream, schedule hoặc batch.
- Kiểm tra ngoại tuyến bằng `python -m unittest tests.integration.test_history_groups tests.integration.test_history_fast tests.integration.test_history tests.integration.test_batch` trong môi trường đã cài package.

## Hàng đợi Bronze bổ sung năm 2026

Chạy tại gốc repo bằng PowerShell. Giữ tiến trình điều phối trong lúc crawl và xử lý các đợt bổ sung.

```powershell
$env:PYTHONPATH='src;.'
.\.venv\Scripts\python.exe -B -u -m scripts.backfill.supplement_queue
```

- Bộ điều phối dùng đường dẫn gốc `data/bronze/supplement/history_2026/` trong chỉ mục Bronze để nhận diện đợt bổ sung. Tệp ORC thực tế nằm trong thư mục ngày. Bộ điều phối loại khóa đã có trong `local.sqlite` và các đợt trước. Tệp trung gian theo ngày UTC và checksum của đợt đã đóng vẫn được giữ nguyên trong `data_artifacts/`.
- Theo dõi `data_artifacts/phase7/historical_backfill/supplement/`. Tệp `staging.json` ghi tiến độ quét và xuất. Tệp `queue.json` cho biết trạng thái chờ hoặc chạy. Mỗi thư mục đánh số có `delta.json` ghi số bài mới, số trùng, lý do loại. Khi bắt đầu xử lý sẽ có `status.json` riêng, với tổng catalog bao gồm cả lịch sử đã nhập.
- Worker chỉ bắt đầu sau khi đợt trước xác nhận hoàn tất, thoát thành công và không có writer khác. Worker dùng lại image, tài nguyên và đích của worker lịch sử thuộc profile đã chọn. Giữ container này sau khi hoàn thành. Từng ngày có manifest bổ sung thuộc tiền tố `history-v4/` để relay bỏ qua. Batch xử lý lại ngày có thêm dữ liệu và tối đa ba ngày kế tiếp có dữ liệu. Đối soát tính cả khóa cũ và mới.
- Sau đợt đầu, trong khi crawler còn chạy, gom thêm ít nhất 100.000 dòng đã lưu cho đợt kế tiếp để tránh xử lý lại cả năm cho từng nhóm nhỏ. Khi crawler kết thúc, lấy cả phần còn lại. Dữ liệu mới chưa được tính vào Gold tới khi Batch ghi thành công.
- Khi bị ngắt, kiểm tra `queue.json`, checkpoint và log container tương ứng, ví dụ `docker logs --tail 20 a2-supplement-mongo-000001` với profile `mongo`. Sau khi khắc phục, chạy lại lệnh trên. Giữ nguyên sổ khóa `queue.sqlite`, các thư mục đợt và checkpoint lịch sử.

## Cấu trúc lưu trữ

Thư mục gốc mặc định trên HDFS là `/a2`. Cấu hình `PHASE7_HDFS_ROOT` xác định kho đang đọc và ghi. Giữ `/a2_live` và `/a2_live_mongo` riêng để tránh trộn dữ liệu thật, dữ liệu chạy lại và dữ liệu thử nghiệm. Trên máy, `data/` là thư mục gốc tương ứng.

```text
bronze/<YYYY-MM-DD hoặc unknown-date>/<hash>.orc
bronze/<YYYY-MM-DD hoặc unknown-date>/<hash>.manifest.json
silver/stream/<YYYY-MM-DD>/<HH>/
silver/batch/<YYYY-MM-DD>/
compact/silver/stream/
compact/silver/batch/
gold/snapshots/<revision>/{events,articles,links,...}/
backups/gold/v1/
flink/checkpoints/
```

Collector trên HDFS chia bài theo ngày xuất bản UTC. Silver Streaming chia thêm theo giờ UTC. MongoDB vẫn giữ Gold đang vận hành. Các bản chụp, bản sao lưu và checkpoint phát sinh trên HDFS khi tác vụ tương ứng chạy. Tạo khung thư mục trên máy không đồng bộ nội dung từ HDFS.

Mỗi tệp Bronze trên máy giữ nguyên một đợt thu thập, kể cả khi các bài trong tệp có ngày xuất bản khác nhau. Ngày thư mục lấy từ dòng đầu theo thứ tự `collected_at`, `crawled_at`, `system_created_at`, `published_at`, `pub_date`. Giờ hệ thống cũ thiếu múi giờ được hiểu là UTC+7. Nếu không xác định được ngày, tệp vào `unknown-date`. Tên tệp là SHA-256 của đường dẫn gốc, ký tự xuống dòng và SHA-256 nội dung. Hai lượt crawl giống nội dung vẫn có thể phân biệt theo tên gốc.

Giữ `data_artifacts/bronze_layout.jsonl`, `data_artifacts/bronze_metadata/` và `data_artifacts/orc_migration/manifest.jsonl` cùng dữ liệu. Chỉ mục nối tên cũ với tệp mới. Các tệp trạng thái của crawler nằm trong `bronze_metadata`. Tên gốc trong sổ kiểm kê lịch sử và hàng đợi bổ sung được giữ nguyên.

Dừng các tiến trình ghi cục bộ trước khi chuyển. Chạy ở thư mục gốc dự án sau khi cài gói. Lệnh đầu ghi chỉ mục theo nhóm trước khi đổi tên và có thể chạy lại sau gián đoạn. Lệnh thứ hai đối chiếu manifest và đọc lại toàn bộ tệp để kiểm tra SHA-256.

```powershell
python -m scripts.maintenance.layout_bronze
python -m scripts.maintenance.layout_bronze --verify
```

Sau khi một lượt xử lý kết thúc, có thể lấy kết quả thật từ HDFS về `data/`. Dùng cùng namespace với lượt chạy. Nếu cần bản chụp Gold mới, xuất revision hiện tại từ MongoDB trước khi tải. Chỉ xuất thư mục checkpoint sau khi Flink đã dừng để tránh sao chép checkpoint đang ghi.

```powershell
docker compose --env-file configs/live.env build batch
docker compose --env-file configs/live.env run --rm --no-deps --entrypoint python batch -m news_platform.storage.backup --export
python -m scripts.maintenance.export_live_data --namespace /a2_live
```

Lệnh tải sao chép Silver, compact, snapshot Gold, mô tả backup và checkpoint hiện có. Bronze cục bộ tiếp tục dùng chỉ mục riêng. Chạy lại lệnh sau các lượt xử lý tiếp theo để lấy thêm kết quả.

Để đọc riêng các bảng sự kiện, bài báo, liên kết và hàng chờ duyệt trên máy, có thể xuất trực tiếp revision đã commit từ MongoDB. Bản xuất cục bộ này phục vụ đọc dữ liệu. Quy trình khôi phục sử dụng bản sao lưu Gold đầy đủ.

```powershell
$env:PHASE7_MONGO_URI = 'mongodb://127.0.0.1:27027/?directConnection=true&replicaSet=a2'
$env:PHASE7_MONGO_DB = 'phase7_live'
python -m scripts.maintenance.export_local_gold
```

## Chuyển các bảng cục bộ sang ORC

Dừng các tác vụ đọc và ghi dữ liệu cục bộ trước khi chuyển. Chạy từ thư mục gốc bằng PowerShell với môi trường Python đã cài các phụ thuộc của dự án.

```powershell
$env:PYTHONPATH='src;.'
.\.venv\Scripts\python.exe -B -m scripts.maintenance.migrate_local_orc
Get-ChildItem data -Recurse -File -Filter *.parquet | Measure-Object
```

Trình chuyển đổi giữ nguyên tên và đường dẫn tương đối, đổi phần mở rộng sang `.orc`. Mỗi bảng được đọc lại, kiểm tra Snappy, kiểu và giá trị trước khi chuyển bản gốc vào `data_artifacts/orc_migration/originals/`. Tệp `data_artifacts/orc_migration/manifest.jsonl` lưu đường dẫn nguồn, đích, bản sao, số dòng và SHA-256 hai định dạng. Giữ manifest cùng các sổ SQLite để Batch nhận ra khóa đã xử lý. Khi tiếp tục sau lỗi, kiểm tra log và các tệp tạm trước khi chạy lại. Không khởi động crawler hay Batch khi có hai định dạng của cùng bảng trong `data/`.

Trong bảng cục bộ, các kiểu Arrow mà ORC không biểu diễn trực tiếp được ánh xạ sang kiểu tương thích. Metadata của cột giữ kiểu ban đầu để `read_table` và `read_frame` phục hồi khi đọc. Không đưa trực tiếp tệp cục bộ vào thư mục HDFS. Worker vẫn xuất theo schema của Medallion và ghi manifest HDFS riêng.

Các checkpoint, báo cáo, model và dữ liệu benchmark có vòng đời riêng. Tệp Parquet trung gian trong `data_artifacts/` của lượt Batch đã đóng được giữ nguyên để khớp checksum. Khi phục hồi một bản cũ, lấy đúng tệp theo trường `backup` và kiểm tra `source_sha256` trước khi dùng.
