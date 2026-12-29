# Phase 3 · Benchmark Streaming của A2

**Kế hoạch hiện tại có 265 lượt.** Giữ nguyên 215 lượt mô tả dưới đây. [B4 mở rộng và B7 120 giây](EXTENSION.md) bổ sung 50 lượt riêng. Xem [tiến độ](reports/progress.md).

Mục tiêu là kiểm tra khả năng xử lý, ghi bền vững và phục hồi cho luồng bài tai nạn. [Audit](reports/repository_audit.md), [hồ sơ dữ liệu](reports/dataset_profile.json) và [môi trường ban đầu](reports/environment.json) ghi các phép đo trước benchmark. Xem thêm [kết luận lưu trữ](../../phase_01_storage/reports/phase_1_final/report.md) và [quyết định Batch](../../phase_02_batch/reports/phase_2/v2/report.md). Mọi lệnh dưới đây chạy từ thư mục gốc bằng PowerShell trên máy thực nghiệm. Dịch vụ, tên topic, volume trạng thái và namespace HDFS phải riêng với A2 đang vận hành.

## Quy trình đã định trước

1. Dùng [dataset.py](dataset.py) đọc volume Phase 2 chỉ đọc và kiểm tra hash hai tệp Extreme. Chọn mẫu theo thứ tự ngày đăng rồi khóa bài. Lấy bản Bronze đầu tiên khớp cả khóa và ngày đăng. Không cấp trường đã trích xuất hoặc quan hệ sự kiện trong tương lai cho worker. Có 20 bài pilot riêng, 800 bài lịch sử, 100 bài replay và 10 đối chứng âm. 400 bài cuối lịch sử cùng 100 bài mới tạo phép chia 80/20. Các mẫu 50, 400 và 800 kết thúc tại cùng thời điểm. Đây là phép thử ưu tiên bài nghi tai nạn, không dùng để suy rộng tỷ lệ tai nạn của toàn bộ báo mạng.
2. [Pipeline chung](pipeline.py) chạy lại chuẩn hóa, lọc, trích xuất, L1 và Gold Batch 72 giờ để tạo các trạng thái lịch sử DuckDB. Từng lượt lấy bản sao độc lập. Bài pilot đăng trước lịch sử nên dùng trạng thái rỗng. Không đưa pilot vào kết quả chính. Không nạp kết quả matching trên tập có bài tương lai.
3. [Producer](producer.py) dùng Kafka 3.9.1 một broker KRaft, một partition, RF1, retention 24 giờ, khóa là `article_key`, ACK all, không nén. Giới hạn message 8 MiB, tối đa một yêu cầu đang truyền trên kết nối để giữ thứ tự khi thử lại. Đặt lịch gửi theo đồng hồ đơn điệu, không đợi consumer. Ghi mốc gửi và callback ACK theo epoch giây. Mốc ACK gồm độ trễ chiều về, không phải timestamp ghi broker. Dữ liệu là JSON UTF-8 có run ID, số thứ tự, khóa, thời điểm đăng gốc, thời điểm thu gốc, mốc gửi và nội dung bài. Trường `original_event_time` chứa ngày đăng phục vụ cửa sổ A2, khác ngày tai nạn được trích xuất.
4. [Worker](worker.py) chuẩn hóa và trích xuất bằng Python dùng chung. L1 chỉ xét bài trong 24 giờ đã đến, có ngày đăng không muộn hơn bài hiện tại. Tái dùng điều kiện chặn và TF-IDF của dự án. Đây là bước mở rộng so với Streaming đang vận hành vốn để Batch kết luận trùng. L2 chỉ xét tin tai nạn chưa trùng, giới hạn 4 giờ và giữ một writer. Không chia theo event ID giả định.
5. Mọi engine dùng state nghiệp vụ chung. Mỗi bài ghi ORC Snappy RF2 theo ngày và giờ UTC tại `/phase3/<run_id>/silver/stream/day=…/hour=…/<article_key>.orc`. Đường dẫn xác định cho phép ghi lại an toàn sau lỗi. DuckDB commit cập nhật Gold và biên nhận có checksum trong một giao dịch. Gặp lại khóa đã commit thì bỏ qua lần ghi lặp. Kiểm tra lại từng tệp và trạng thái nghiệp vụ khi xong. Bản thử dùng khóa bài cho cả message ID và article ID vì mỗi khóa trong corpus chỉ có một phiên bản. Chưa xác nhận trường hợp cập nhật nội dung mới trên chính khóa cũ.
6. Cơ chế này nhắm đến giao ít nhất một lần với đầu ra hiệu dụng một lần trong phạm vi replay đã kiểm tra. Kafka, DuckDB và HDFS không cùng một giao dịch nguyên tử. Checkpoint framework không đủ để bảo đảm exactly-once toàn hệ thống. Việc dừng trước khi ghi mà vẫn xác nhận offset sẽ gây rủi ro mất bài. Không dùng kết quả Batch cuối kỳ làm chuẩn Streaming.

### Phạm vi riêng từng engine

| Engine | Công việc riêng | Kiểm soát thứ tự và phục hồi |
|---|---|---|
| S0 | Kafka Consumer Python xử lý từng bản tin | Xác nhận offset sau writer |
| S1 | Pool tiến trình chỉ nhận bước `prepare`, tối đa 8 bản tin mỗi poll | Duyệt kết quả theo thứ tự đầu vào, writer như S0 |
| S2 | Quix Streams, Kafka native, callback StreamingDataFrame đồng bộ | At-least-once, commit mỗi bản tin. Không thay state nghiệp vụ bằng changelog Quix |
| S3 | Spark Structured Streaming local, Kafka source, Python UDF trên executor, micro-batch tối đa 64 offset | Duyệt tuần tự kết quả đã chuẩn bị trong foreachBatch, dùng checkpoint Spark và sink idempotent |
| S4 | Flink local JVM, nguồn Kafka, keyed operator giữ offset cuối đã ghi | ACK đồng bộ qua HTTP loopback với Python, checkpoint Flink. Một partition nên tăng parallelism không tạo thêm luồng ghi độc lập |

Cùng máy, mỗi lúc một engine trong cgroup 4 CPU và 5 GiB gồm tiến trình con, JVM, Python và harness trong container. Kafka và HDFS có ngân sách riêng. Cấu hình chỉ phản ánh chạy cục bộ. Không coi đây là thử nghiệm cluster nhiều máy hay thử nghiệm các backend state nghiệp vụ khác nhau. Tách chi phí khởi động, dựng state và tải động của từng lượt khi diễn giải kết quả.

## Kịch bản và ngân sách

[Định nghĩa lịch gửi](scenarios.py) dùng seed mặc định 31. Các chỉ số dưới đây là **kế hoạch**, kết quả hợp lệ phải có JSON chứng minh. Giữ ba lần B0 đã hoàn tất. Theo yêu cầu thay đổi lúc 18h01, mỗi kịch bản B1–B6 chỉ chạy hai lần độc lập cho từng engine. Tổng cộng 215 lượt, 10.030 bản tin. Với hai lượt, chênh lệch giữa hai số đo chỉ mang tính mô tả. Vòng kiểm tra nhanh và pilot tách phiên riêng.

| Nhóm | Mẫu mỗi lần lặp | Số tin | Phạm vi |
|---|---|---:|---|
| B0 | 1 | 112 | 100 khóa tin, 10 đối chứng âm, hai lần gửi lại, bài sớm bị trì hoãn |
| B1 | 2 | 151 | 51 tin theo khoảng thu thật trong 29,746 giây và 100 tin phát nhanh 100.000 lần |
| B2 | 3 | 160 | Đợt 10, 50 và 100 tin, không chèn thời gian nghỉ |
| B3 | 3 | 300 | 100 tin mỗi mức 3,4722, 10 và 34,7222 tin/giây, chờ xả hàng đợi |
| B4 | 3 | 60 | Cùng 20 tin đầu với lịch sử 50, 400 và 800 bài |
| B5 | 8 | 164 | Sáu loại lỗi, F1 và F2 có hai điểm dừng |
| B6 | 1 | 0 | Đo idle ngắn 30 giây. Tái dùng tải B1 và B3 cho tài nguyên khi có tin |

**Giới hạn tải.** 51 bản tin B1 là một đợt thu thật, không đại diện cho trung bình cả ngày. Phần tăng tốc nén cả quãng trống gần 25 ngày do nạp lịch sử. Mục tiêu 300/ngày tương ứng 288 giây một tin ở tốc độ đều. Lịch `sparse` riêng trong mã kéo dài 7 giờ 55 phút 12 giây cho 100 bài. Chỉ coi lịch này đã đo nếu có raw results tương ứng. Không suy ra chi phí nhàn rỗi 15 phút từ cửa sổ 30 giây. B2 không nhân bản lên 300 vì chỉ có 100 bài mới. B4 chưa kiểm tra lịch sử 10.000–250.000 bài tai nạn. Các mốc 1.000× và 10.000× của B3 kiểm tra giới hạn kỹ thuật, không phải dự báo.

**Ước lượng trước full.** Một vòng một engine có 21 lượt và 947 bản tin. Kế hoạch ban đầu cho năm engine chạy ba vòng có 315 lượt, 14.205 bản tin. Tổng khoảng chờ lịch gửi và idle tối thiểu 38,6 phút, chưa tính startup, xử lý khi dồn tin, phục hồi, kiểm tra và xả hàng đợi. Nếu các phần bổ sung mất trung bình 10–60 giây mỗi lượt, tổng ngân sách khoảng 1,5–5,9 giờ. Đây là phân tích độ nhạy theo giả định, chưa phải ETA từ số liệu vận hành. Corpus gốc 1,79 MB. Dự trù ít nhất 10 GiB đĩa trống cho bản sao DB, tệp ORC nhỏ, Kafka log và checkpoint, ngoài model, image và volume Phase 2. Ví dụ, nếu mỗi lượt giữ 20 MiB state thì riêng 315 bản sao cần 6,15 GiB. Cộng trần processor, Kafka và bốn container Hadoop được 8,5 GiB, lớn hơn 7,61 GiB máy ảo Docker đã kiểm kê. Theo dõi mức dùng thực tế và OOM trước khi chạy toàn bộ. Không tăng hạn mức riêng cho một engine.

### Fault tolerance

- F1 dừng PID xử lý, F2 dừng nhóm tiến trình ứng dụng. Cả hai thử trước ghi HDFS và sau commit DuckDB nhưng trước xác nhận offset hoặc checkpoint. Với S1, PID writer và worker con tiền xử lý là hai vai trò khác nhau. Phân biệt khởi động lại do harness với phục hồi tự động.
- F3 gửi lại bốn khóa sau 20 bài. F4 đưa bài có ngày đăng muộn nhất lên đầu, bài sớm nhất xuống cuối và đảo phần giữa theo seed. Dữ liệu giữ nguyên mốc gốc.
- F5 tạm dừng broker thử nghiệm, F6 tạm dừng NameNode thử nghiệm trong ba giây bằng [observer](faults.ps1). Đo khoảng thực tế từ tệp `.paused` và `.restored`. Đây là mô phỏng dịch vụ không phản hồi. Tạm dừng NameNode có thể ảnh hưởng phát hiện DataNode và tạm dừng broker ảnh hưởng cả ACK producer. Không suy ra đặc tính của mọi lỗi mạng hoặc mất ổ.

## Hướng dẫn chạy

Cần Docker Desktop Linux, Compose, cgroup v2, Python host để chạy audit và matplotlib để vẽ. Dùng đúng [tệp và model của Phase 2](../../phase_02_batch/reports/phase_2/README.md) cùng volume `a2p2_state`. Nếu chưa có volume, thực hiện phần dựng các snapshot của Phase 2 trên checkout thử nghiệm riêng. Không ghi đè raw results cũ. Khi đã có snapshot thì không chạy lại Batch benchmark.

```powershell
$env:GIT_COMMIT = git rev-parse HEAD
docker volume inspect a2p2_state
docker compose -p a2phase1 -f infra/phase1/compose.yaml up -d --scale dn=3
docker exec a2phase1-nn-1 hdfs dfsadmin -report
docker compose -f phase3/compose.yaml up -d kafka
# Chỉ dựng ảnh nền khi máy chưa có a2p2full
docker build -f scripts/phase2.Dockerfile -t a2p2full scripts
docker build -f phase3/Dockerfile -t a2p3 phase3
docker build -f phase3/engines/flink.Dockerfile -t a2p3jvm phase3/engines
docker build -f phase3/engines/Dockerfile.all -t a2p3all phase3/engines
```

Chờ report Hadoop xác nhận ba DataNode sống. Đặt `P3_IMAGE` theo engine. S0/S1 dùng ảnh nền, S2 cần Quix, S3/S4 cần connector JVM. Chỉ chạy `--engine all` khi image đã có đầy đủ dependency của cả năm. So khớp phiên bản giữa các môi trường. Cần mạng khi tải dependency để build image. Lúc benchmark chỉ truy cập dịch vụ nội bộ và dùng model ngoại tuyến.

```powershell
$env:P3_IMAGE = "a2p2full"
.venv/Scripts/python.exe -m phase3.audit
$env:P3_IMAGE = "a2p3all"
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.dataset
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.pipeline
.venv/Scripts/python.exe -m unittest phase3.tests.test_replay phase3.tests.test_analysis
```

Dùng volume Phase 3 mới khi thay đổi dữ liệu hoặc logic chuẩn bị. Snapshot theo kích thước đã tồn tại được dùng lại. Không xóa volume hay thư mục dữ liệu A2 chính.

Trước khi chạy kịch bản có F5/F6, mở observer trên host. Chỉ dùng hai cụm Compose thử nghiệm nói trên. Kiểm tra không có observer cũ đang giữ phiên, không có dịch vụ đang bị tạm dừng. Tệp `stop` là cờ dừng riêng bên trong thư mục tín hiệu Phase 3.

```powershell
New-Item -ItemType Directory -Force phase3/signals | Out-Null
if (Test-Path -LiteralPath phase3/signals/stop) { Remove-Item -LiteralPath phase3/signals/stop }
$observer = Start-Process -WindowStyle Hidden -PassThru -FilePath powershell.exe -ArgumentList '-NoProfile','-File','phase3/faults.ps1'
```

Thử kết nối và tính đúng của S0 trước. Dùng các tên phiên mới với seed thống nhất, tách quick, pilot và full. Chỉ thử các giá trị tuning trong pilot rồi khóa trước full. Các tham số tuning lần lượt là số worker S1, timeout polling Quix, trigger Spark theo giây và parallelism Flink. Không chọn cấu hình từ kết quả full.

```powershell
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.runner --help
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.runner --engine S0 --mode quick --session smoke --benchmark B0 --repeats 1 --seed 31
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.pilot
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.runner --engine all --mode full --session official --benchmark B0 --repeats 3 --seed 31
docker compose -f phase3/compose.yaml run --rm -T processor python -m phase3.runner --engine all --mode full --session official --benchmark all --repeats 2 --seed 31 --resume
```

Ảnh chung a2p3all chạy tuần tự cả năm engine. Pilot chọn P95 thấp nhất trên 20 tin trong các lượt đúng và lưu vào locked.json. Đây là một lần thử mỗi tham số, kết quả có thể dao động. Runner đọc khóa này khi chạy full. Để tái lập cấu hình đã công bố, giữ nguyên tệp khóa và bỏ qua lệnh pilot. Dùng cùng tên phiên so sánh. Dùng `--resume` để tiếp tục phần còn thiếu. Giới hạn bằng `--benchmark B1 --workload trace --history 400` nếu chỉ cần tái lập một phép đo. Không truyền `--history` khi chạy toàn bộ B4 vì cần so sánh các mức riêng. Giữ cả lượt lỗi. Không chạy tiếp xếp hạng nếu chưa xác nhận B0 của từng engine.

```powershell
New-Item -ItemType File -Force phase3/signals/stop | Out-Null
Wait-Process -Id $observer.Id
.venv/Scripts/python.exe -m phase3.analysis official --out phase3/reports/official
```

## Đọc số đo và chọn công nghệ

- Một phiên dùng một topic mới và một tiến trình xử lý đã làm nóng bằng bốn tin pilot. Mỗi kịch bản đổi trạng thái nghiệp vụ và đường dẫn ghi. Thời gian khởi động engine của phiên có thể xuất hiện trong nhiều dòng kết quả. Không cộng lặp chỉ số này để tính tổng thời gian.
- Lag trong harness đếm số lần gửi đã bắt đầu trừ số thứ tự đã xử lý xong. Chỉ số này bao gồm cả hàng chờ phía producer và khác với hiệu offset của consumer group tại broker. [Monitor](metrics.py) lấy mẫu cgroup khoảng 200 ms một lần. CPU chuẩn hóa theo hạn mức bốn CPU, RAM tính bằng MiB sau khi trừ `inactive_file`, lưu lượng mạng có cả loopback. Đỉnh ngắn hơn chu kỳ lấy mẫu có thể bị bỏ sót.
- Latency đầu cuối đo từ lúc producer gửi đến sau writer commit. Thời gian này không bao gồm chờ Kafka commit offset sau khi writer trả về. Queue từ lúc gửi đến lúc bắt đầu tiền xử lý có cả truyền mạng, chờ poll và điều phối. Các chỉ số theo bản tin và biến động giữa các lượt là hai phân bố riêng. Không lấy trung bình P95 của nhiều lượt rồi gọi là P95 gộp. P99 cần ít nhất 100 mẫu.
- Tại B3, định nghĩa đạt tải nếu đầu ra đúng, xử lý được ít nhất 95% tốc độ đặt, xả backlog không quá 5% thời lượng và trung vị lag nửa sau không tăng quá một tin so với nửa đầu. Chỉ ghi nhận mức cao nhất vượt qua mọi lượt. Đây là kiểm tra trên cửa sổ hữu hạn. Không ngoại suy thành giới hạn dài hạn.
- [Phân tích](analysis.py) kiểm tra đủ ba lượt B0 và hai lượt mỗi kịch bản B1–B6, tính đúng, ngân sách chung, hash dữ liệu, số bài và seed so với S0. Thiếu chỉ số thì để trống. Nếu chưa có hai cấu hình đủ điều kiện, không xếp hạng.
- Điểm gồm P95 trace 30%, tài nguyên 25%, phục hồi 20%, tỷ lệ P95 lịch sử lớn/nhỏ 10%, P95 đợt lớn 10%, tải B3 cao nhất đạt 5%. Tài nguyên lấy trung bình bốn điểm CPU và RAM rỗi, CPU giây mỗi bài và RAM trung bình khi chạy trace. Phục hồi dùng trung bình các trung vị của F1, F2 ở hai điểm dừng cùng F5 và F6.
- Chuẩn hóa tuyến tính từ 0 đến 100 trong các ứng viên đủ điều kiện. Chi phí thấp được điểm cao, riêng thông lượng thì ngược lại. Bằng nhau cùng 100, số đo bằng 0 vẫn hợp lệ trừ trường hợp chia cho 0. Kiểm tra độ nhạy khi tăng riêng từng trọng số của tải, lỗi hoặc tài nguyên thêm 20 điểm phần trăm, thay hệ số tăng state bằng P95 tuyệt đối mức lớn nhất và dịch 20 điểm từ latency sang burst.
- Chỉ dùng dữ liệu hợp lệ để vẽ. Nếu chưa xong engine hoặc phép thử bắt buộc thì trạng thái còn **PARTIAL** hoặc **BLOCKED**. Chưa tự động thay công nghệ trong pipeline vận hành.
