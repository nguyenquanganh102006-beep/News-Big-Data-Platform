# Phase 2 · Đo một kỳ Batch đã đến hạn

Đọc [phân tích dữ liệu](../../../phase_00_data_analysis/reports/phase_0_1_data_and_system_analysis.md), [quy tắc đo](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md), [hợp đồng lưu trữ](../../../phase_01_storage/reports/phase_1_final/report.md), [A2](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_baseline_final.md) và [luồng trực tiếp](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/a2_live_pipeline.md). Mã thử nghiệm chỉ chạy trong container riêng. Không trỏ vào Kafka, Journal hoặc dashboard đang phục vụ.

[Tiến độ](progress.md) · [Kết luận v2](v2/report.md) · [Đối chiếu](v2/correctness.md) · [CSV](v2/summary.csv)

## Bản mở rộng v2

[Xem cách chọn cửa sổ](workload.md) và [giới hạn độ phủ nhãn](coverage.md). Các JSON trong `raw/` là vòng gốc v1. Tệp có tên `stress` luôn là **Backlog Stress**. V2 dùng lại chính hai snapshot Normal và Backlog. Tách High Load và Extreme Load thành hai snapshot mới. Dữ liệu văn bản ở máy cục bộ, không đồng bộ lên Git.

| Phần | v1 | v2 |
|---|---|---|
| Dữ liệu | Normal, Backlog | Normal, Backlog, High, Extreme |
| Worker độc lập | 2 | 4 |
| Spark | local[2], 2 partition sau shuffle | local[4], 4 partition sau shuffle |
| Hadoop Streaming | 2 mapper, 1 reducer | 4 mapper, 1 reducer |
| Đo khử trùng | Gộp | Tách tạo đặc trưng và phần quyết định |
| Kết quả | [Vòng gốc](report.md) | [Dữ liệu v2](v2/raw) |

Cấu hình v2 dùng toàn bộ 4 CPU trong đoạn có thể chia, một tác vụ mỗi worker. Mỗi worker giới hạn Polars, BLAS và OpenMP một luồng để tránh nhân số luồng con. Polars trong tiến trình chính giữ mức 4. Tất cả dùng cùng cgroup 4 CPU và 5 GiB kể cả JVM. Giữ một reducer để khôi phục thứ tự. Thử tích hợp trước khi chạy với 512 dòng mô phỏng, cả ba ứng viên đều khớp B0. Không chỉnh số worker theo tải. Chạy lại cả B0 để có thời gian riêng của khối tạo đặc trưng. Chỉ so sánh trong cùng phiên bản.

## Dựng môi trường và tái lập v1

Cần Docker Linux với cgroup v2, Compose v2, Python trên máy chủ có matplotlib. Dùng bản mã nguồn cùng commit, giữ nguyên kết thúc dòng vì A2 băm byte mã nguồn. Cần 4 tệp JSONL cục bộ trong `data_artifacts/phase_0_2` đúng [manifest](../../../phase_00_data_analysis/reports/phase_0_2/manifest.json), bản duyệt `data_artifacts/filter_review_20261117/full_review/reviewed_classified.parquet` và cache mô hình `data/models/fastembed` của dự án. Các tệp này chỉ được gắn đọc. Không tải bài trong lúc đo.

Dùng checkout thử nghiệm riêng. Đổi tên thư mục kết quả đã có để lưu trữ trước khi chạy lại từ đầu. Chỉ dùng volume Docker `a2p2_state` trống khi chuẩn bị mới. Xem [môi trường đã đo](environment.json) để đối chiếu các phiên bản khi dựng lại image.

```powershell
docker compose -p a2phase1 -f infra/phase1/compose.yaml up -d --scale dn=3
docker build -f scripts/phase2.Dockerfile -t a2p2full scripts
docker exec a2phase1-nn-1 hdfs dfsadmin -report
New-Item -ItemType Directory -Force docs/benchmark/phase_2/raw
docker compose -f scripts/phase2.yaml run --rm -T batch python -m scripts.phase2_state normal stress
python -m scripts.phase2_suite
python -m scripts.phase2_summary
```

Kiểm tra đủ 3 DataNode hoạt động trước khi đo. Lệnh chuẩn bị từ chối ghi đè trạng thái đã có. Lệnh suite chạy từng container, dừng khi gặp lỗi và bỏ qua các JSON đã ghi nếu tiếp tục. Lưu cả bản lỗi. Không tính trung bình cặp thiếu lượt đạt. Khi hoàn tất có thể dừng cụm riêng bằng `docker compose -p a2phase1 -f infra/phase1/compose.yaml down`. Volume trạng thái sau Streaming vẫn còn để kiểm tra.

## Hợp đồng đo

- Kiểm tra SHA-256 từng split trước khi sử dụng. Phát lại envelope ở đầu vào Journal theo thứ tự đã khóa, bỏ thời gian truyền Kafka. BulkState nạp lịch sử vào Journal rỗng và tạo chỉ mục processing_state. A2 chạy Streaming rồi đối soát lịch sử tại ranh giới. State.ingest nạp phần mới, chỉ chạy Streaming và công bố. Không lấy thêm thân bài. Giữ annotation, fingerprint, phiên bản xử lý và mô hình mặc định. Sao chép toàn bộ trạng thái đã đóng và xác minh SHA-256 trước mỗi lượt.
- Mỗi lượt nạp bản sao vào namespace HDFS mới, xác minh đọc lại, RF2 và số file. Bronze theo ngày UTC. Silver Streaming theo giờ, Silver Batch theo ngày. Chỉ mục schema trong bộ nhớ khôi phục kiểu thời gian UTC và kiểu null của Polars. Đọc các giờ thuộc ngày mà A2 yêu cầu rồi khôi phục thứ tự. Journal vẫn cung cấp payload Bronze chuẩn hóa. Ghi cả ORC và bản Parquet cục bộ tương thích A2, tính toàn bộ chi phí ghi. Kiểm tra lại ORC sau đo.
- Mỗi lượt là tiến trình mới, không làm nóng engine, không xóa page cache hệ điều hành. Tất cả cùng đọc lại HDFS một lần để xác minh trong lúc chuẩn bị. Thứ tự B0 → B1 → B2 → B3 ở vòng một và đảo ngược ở vòng hai, mỗi vòng Normal rồi Stress. HDFS dùng riêng 1 CPU và 640 MiB mỗi container. Driver, JVM và worker chung 4 CPU, 5 GiB, không swap.
- Đặt đồng hồ đối soát ở cuối split trừ 1 µs, dùng điều kiện đến hạn 86.400 giây của Runtime. Stress dồn 42 giờ tin vào một lần đến hạn để kiểm tra tồn đọng. Cửa sổ vẫn 72 giờ. Không đợi 24 giờ trên đồng hồ thật. Không ép backfill. A2 giữ nguyên xử lý ngày muộn và ngữ cảnh khi phát sinh.
- Setup gồm nhân bản, mở Journal, annotation và nạp HDFS. Startup gồm tạo adapter và phiên Spark nếu có. Import Python chung và tạo container nằm ngoài phép đo. Từ Runtime.materialize tới khi trả về sau publish là thời gian xử lý, gồm cả worker khởi tạo trễ, khởi chạy job Hadoop, truyền dữ liệu, sắp thứ tự, ghi và commit. Sau đo mới đóng engine, kiểm tra và dọn dữ liệu. Thông lượng dùng số khóa mới hoặc thay đổi thực sự cần đối soát đã hoàn tất chia cho giây xử lý. Giữ đủ dữ liệu nếu vượt 600 giây.
- Bộ đếm CPU và I/O lấy chênh lệch cgroup của container xử lý và giao diện mạng trong namespace. CPU % theo hạn mức 4 lõi. Peak RAM là working set trừ inactive_file, dung lượng tạm là tổng file dưới /tmp, lấy mẫu mỗi 200 ms từ lúc khởi tạo đến hết xử lý. Disk I/O phụ thuộc cache và flush bất đồng bộ. Network gồm loopback, không cộng lưu lượng sao chép nội bộ HDFS vào engine. Spark lấy task và shuffle từ event log. Hadoop dùng counter job. Không suy ra mức sử dụng cụm vật lý.
- [Kiểm tra](correctness.md) gồm SHA-256 tập đa dòng theo Phase 0.2, nhãn, trích xuất, liên kết trùng, Journal, thành viên sự kiện, review và thương vong. Bỏ thời điểm ghi và chuẩn hóa ID sự kiện theo tập khóa. Đây là kiểm tra tương đương với B0, không xác nhận độ chính xác ngoài đời.


## Chạy v2

Dùng môi trường trên và hai snapshot đã tạo bằng `scripts.phase2_state normal stress`. Có thể bỏ qua suite v1 khi chỉ cần chạy v2. Phải có đủ tám tệp JSONL và cùng SHA-256 với [manifest mở rộng](extended/manifest.json). Nếu cần dựng hai tải mới từ Bronze, xem [quy trình](workload.md). Lưu riêng các JSON kết quả cũ trước khi tái lập trên checkout mới. Giữ nguyên `extended/`, di chuyển các tệp mô tả snapshot và thư mục `v2/` ra ngoài trước khi chạy từ đầu. Dùng đúng image đã khóa trong `environment.json` cho toàn bộ lượt của một máy. Nếu dựng lại trên máy khác, lưu fingerprint image mới bằng bước thu môi trường của suite v1 và ghi kết quả thành một đợt riêng.

```powershell
$env:PYTHONPATH = "src"
python -m scripts.phase2_dataset verify
python -m scripts.phase2_v2 normal stress
docker compose -f scripts/phase2.yaml run --rm -T batch python -m scripts.phase2_state high
docker compose -f scripts/phase2.yaml run --rm -T batch python -m scripts.phase2_state extreme
python -m scripts.phase2_v2 high extreme
docker compose -f scripts/phase2.yaml run --rm -T batch python -m scripts.phase2_windows
python -m scripts.phase2_scale
python -m scripts.phase2_progress
```

Mỗi lệnh suite chạy lần lượt B0 đến B3 cho từng tải trong nhóm, rồi B3 đến B0. Không chạy song song các ứng viên. Suite tự đặt `PHASE2_WORKERS=4` khi khởi chạy container, lưu từng lượt kể cả lỗi. Nếu container chết, lưu trạng thái Docker, thời gian tường và điểm quan sát gần nhất nếu có. Tệp progress tạm lấy mẫu khoảng 3 giây, chỉ cho biết các công đoạn đã kết thúc. Không quy thời gian này thành thời gian chạy thành công. Tách việc dừng tại giới hạn RAM với lỗi ứng dụng bằng cờ OOM và thông báo lỗi. Không thay đổi kích thước bộ dữ liệu.

Biểu đồ tỷ trọng tính thời gian toàn khối tạo đặc trưng gồm cả truyền dữ liệu và điều phối. B0 thực hiện khối này bằng các vòng lặp Python gốc. Phần còn lại chạy chung, có các thư viện đa luồng. Tỷ trọng này không đo riêng thời gian scheduler hoặc tỷ lệ CPU chạy song song. Thời gian tính và quyết định trùng gồm các đặc trưng còn gắn với bước so sánh, vector hóa, guard và chọn bản gốc. Chi phí tạo worker khi nhận việc, serialization và shuffle được giữ trong đường xử lý.
