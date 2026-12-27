# Phase 3 V2 · Streaming theo A2

[Tiến độ](reports/progress.md) · [Pilot](reports/pilot.md) · [Manifest](reports/manifest.json) · [Oracle](reports/oracle.json) · [Kết quả từng lượt](results/)

V1 và bản thử L1 trong thư mục cha giữ nguyên. Chỉ dùng số đo mới trong thư mục này. Không thay pipeline thật. Phiên bản này bỏ so trùng văn bản 24 giờ khỏi Streaming, tăng ngân sách 4 lên 8 CPU và đổi cách thực thi theo engine. Chênh lệch với V1 phản ánh cả ba thay đổi. Batch vẫn khử trùng nội dung, đối soát mỗi 24 giờ với cửa sổ 72 giờ.

## Thứ tự chạy

Sau B0 và 5 lượt B1 đã lưu, ưu tiên B6 → phần còn lại của B1 → B2 → B4 → B3 → B5 → B7 theo tổng thời gian còn lại ước tính từ pilot. Giữ thứ tự kịch bản trong từng nhóm.

## Luồng thực thi

```text
S0  Kafka 1 partition → KafkaConsumer → inbox → xử lý tuần tự
S1  Kafka 4/8 → KafkaConsumer → inbox → journal → pool 2/4/6/8 tiến trình
S2  Kafka 4/8 → Quix StreamingDataFrame × 2 → RocksDB + changelog → inbox → journal → pool
S3  Kafka 4/8 → Spark Structured Streaming → checkpoint + inbox → journal → RDD.mapPartitions
S4  Kafka 4/8 → Flink source → keyBy + state + timer → HTTP theo lô → inbox → journal → pool

inbox → State.ingest → bài có thay đổi → filter → extract → Silver ORC Snappy RF2
      → ứng viên 4 giờ → tính điểm L2 → Provisional Gold → checkpoint A2
```

Kafka và HDFS dùng dịch vụ thử nghiệm, ba DataNode. Mỗi lượt có topic, group, checkpoint, journal và đường dẫn HDFS riêng. SQLite WAL FULL trước ACK giữ nguyên bytes, tọa độ Kafka và thứ tự phát chung. S0 cũng kiểm tra inbox và ghi journal. A2 kiểm tra dấu vân tay thông điệp và phiên bản theo nguồn cùng URL chuẩn hóa. Tách lô khi gặp lại một khóa. Chỉ lọc và trích xuất bản mới hoặc thay đổi. Xử lý offline với nhãn duyệt cố định. Luôn giữ `is_duplicate=False`, `duplicate_status=unchecked`. Không gọi bước L1. TF-IDF và mô hình ngữ nghĩa vẫn dùng trong L2.

Bài ở hai partition có thể tạo cùng sự kiện. Một chủ sở hữu journal và Gold áp dụng theo thứ tự phát, gọi truy vấn ứng viên từng bài sau các thay đổi trước đó. Không truy vấn trước cả lô bằng một snapshot cũ. Đó là điểm tuần tự chung có thể giới hạn throughput. Trích xuất độc lập và ghi Silver có thể song song. Spark thu micro-batch có giới hạn về driver để xét phiên bản rồi phân tán bài đã thay đổi. Flink dùng thời gian xuất bản và watermark, timer theo đồng hồ để xả cả tin muộn. L2 kiểm tra past_only. Cập nhật dùng apply_gold của A2 để xét lại liên kết. Mỗi phiên bản Silver ghi theo khóa và fingerprint, chỉ mục giữ phiên bản hiện hành.

## Kiểm chứng

Oracle chạy từng tin qua State.ingest, silver_rows, apply_gold và checkpoint của A2, thử lại cùng offset. Dùng 16 tin chẩn đoán gốc và 3 lần gửi bổ sung gồm gửi lại, cập nhật mô phỏng, bản chụp cũ. Kiểm tra 19 thông điệp với 15 khóa. So khớp checksum logic sau đọc lại ORC, phiên bản, trạng thái, bài Gold, liên kết, review và tổng hợp. B0 và thử phục hồi dùng oracle trực tiếp. Các tải khác đối chiếu với lượt S0 hợp lệ đầu tiên của cùng kịch bản và cùng hash đầu vào. Đây là kiểm tra tương đương triển khai, không đo độ chính xác nhãn thực địa.

F1 gây ngoại lệ và dựng lại bộ xử lý nghiệp vụ trong ứng dụng. F2 dừng cả nhóm tiến trình rồi supervisor khởi động lại. Hai điểm tiêm lỗi là trước ghi Silver và sau commit tiến độ. F3 gửi lại bài ở offset mới. F4 đảo thứ tự. F5/F6 tạm dừng Kafka hoặc NameNode thử nghiệm 3 giây. Checkpoint framework xác nhận bàn giao inbox. Không khẳng định exactly-once xuyên hệ thống. Trễ tính từ gửi đến xác nhận bền vững, không tính Serving. Với các tin đã commit nhưng chưa trả xác nhận, lấy thời điểm đọc lại sau restart. Các thời gian lô chia đều khi không tách được từng bản ghi. Identity đo hàm fingerprint, thời gian SQL tra cứu nằm trong journal. Chi phí Gold gồm điều phối và cập nhật sau khi trừ truy vấn và chấm điểm.

B3 đo tải hữu hạn, đạt nếu hoàn tất ít nhất 95% tốc độ trong cửa sổ và cuối cửa sổ tồn không quá mức giữa kỳ cộng một. B7 dùng quy tắc cố định trong phase3/load_metrics.py, xả tối đa 600 giây. Lag là số tin đã gửi chưa hoàn tất. Cấp phát và giám sát theo cgroup, tách Kafka và HDFS. Các kết quả chỉ áp dụng cho Docker một máy.

## Tái lập trên Windows

Cần hạ tầng Phase 3 đã cô lập, image a2p3all, volume a2p3_state chứa extended.json đúng SHA-256 của Phase 3 và model cùng dữ liệu review cục bộ. Từ thư mục gốc chạy PowerShell.

```powershell
$env:V2_IMAGE='a2v2live'
$env:V2_CPU='8'
docker build -t a2v2live phase3/v2/a2/engines
$compose = @('compose','-f','phase3/compose.yaml','-f','phase3/v2/compose.yaml','run','--rm','-T','processor')
docker @compose python -m unittest phase3.v2.a2.test_contract
foreach ($step in 'snapshot','history','oracle','preflight') {
    docker @compose python -u -m "phase3.v2.a2.$step"
    if ($LASTEXITCODE) { throw $step }
}
# Chạy infra.ps1 ở cửa sổ riêng trong suốt phép đo
powershell -ExecutionPolicy Bypass -File phase3/v2/infra.ps1
# Từ cửa sổ thứ hai
powershell -ExecutionPolicy Bypass -File phase3/v2/a2/measure.ps1
```

Chạy lại measure.ps1 để tiếp tục các lượt thiếu. Dùng checkout và volume thử nghiệm riêng nếu muốn đo mới từ đầu. Giữ kết quả lỗi, không ghi đè. Chạy `.venv/Scripts/python.exe -m phase3.v2.a2.progress --edges 19 --pid PID --log LOG` để theo dõi tiến trình PowerShell có PID và tệp stdout tương ứng. Tổng hợp bằng `.venv/Scripts/python.exe -m phase3.v2.a2.report --edges 19`. Chỉ mở 265 lượt sau khi cấu hình được chọn qua đối chiếu và hai bài thử phục hồi trên cả 5 engine.
