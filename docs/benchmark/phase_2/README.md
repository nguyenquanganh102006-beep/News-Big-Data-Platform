# Phase 2 · Đo một kỳ Batch đã đến hạn

Đọc [phân tích dữ liệu](../phase_0_1_data_and_system_analysis.md), [quy tắc đo](../phase_0_2_methodology.md), [hợp đồng lưu trữ](../phase_1_final/report.md), [A2](../../a2_baseline_final.md) và [luồng trực tiếp](../../a2_live_pipeline.md). Mã thử nghiệm chỉ chạy trong container riêng. Không trỏ vào Kafka, Journal hoặc dashboard đang phục vụ.

## Tái lập từ thư mục gốc

Cần Docker Linux với cgroup v2, Compose v2, Python trên máy chủ có matplotlib. Dùng bản mã nguồn cùng commit, giữ nguyên kết thúc dòng vì A2 băm byte mã nguồn. Cần 4 tệp JSONL cục bộ trong `data_artifacts/phase_0_2` đúng [manifest](../phase_0_2/manifest.json), bản duyệt `data_artifacts/filter_review_20261117/full_review/reviewed_classified.parquet` và cache mô hình `data/models/fastembed` của dự án. Các tệp này chỉ được gắn đọc. Không tải bài trong lúc đo.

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
