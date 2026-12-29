# Tái lập Phase 1 trên máy độc lập

Bộ đo chỉ thao tác trên thư mục tạm của hệ điều hành và namespace riêng của cụm Docker `a2phase1`. Không trỏ vào HDFS thật. Cụm này tắt xác thực, giới hạn cổng ở loopback và dùng ổ ghi tạm của container. Không dùng để phục vụ dữ liệu thật. Máy cần Docker Compose v2 với Linux containers, hỗ trợ cổng động và quyền quản lý container qua Docker SDK.

## 1. Chuẩn bị trước khi bấm giờ

1. Từ thư mục gốc repo, chuẩn bị môi trường Python và bộ [Phase 0.2](../../../phase_00_data_analysis/reports/phase_0_2_methodology.md). Cần đủ bốn JSONL để xác minh bộ dữ liệu. Chỉ history và normal được đưa vào kịch bản storage.
2. Nếu có tiến trình crawl lịch sử đang chạy, tạo tệp STOP theo hướng dẫn trong script crawler, đợi trạng thái paused và số accepted bằng saved. Kiểm tra không còn lượt tải nền khác. Ghi lại tình trạng để khôi phục sau phép đo. Không xóa checkpoint, không lấy bài mới. Chọn máy trống, cùng ổ lưu tạm và chính sách nguồn điện cho mọi cấu hình.
3. Cài dependency và tải image trước lượt đo. Phiên bản tham khảo Python 3.10.11, PyArrow 25.0.1, psutil 7.2.2, Docker SDK 7.2.0, Docker Engine 29.9.3, apache/hadoop 3.4.1 (digest sha256:69ffa97339aff768c4e6120c3fb27aa04c121402b1c8158408a5fb5be586a30e). Tránh thay phiên bản giữa các lượt.

~~~powershell
$python = ".venv/Scripts/python.exe"
$env:PYTHONPATH = "src;tests"
& $python -m pip install -e ".[phase02,phase1]"
& $python scripts/phase02_dataset.py verify
& $python -m unittest test_phase02_dataset test_phase02_metrics test_phase1_codec test_phase1_storage
docker pull apache/hadoop:3.4.1
docker compose -p a2phase1 -f infra/phase1/compose.yaml config
docker compose -p a2phase1 -f infra/phase1/compose.yaml up -d --scale dn=1
~~~

Cấu hình [Compose](../../infra/phase1/compose.yaml) có một NameNode, mỗi node tối đa 1 CPU, 640 MiB RAM và Java heap tối đa 320 MiB. Xem [cấu hình HDFS](../../infra/phase1/hdfs-site.xml) và [hệ thống tệp](../../infra/phase1/core-site.xml). Đợi NameNode hiển thị một DataNode ở http://127.0.0.1:19870. Không khởi động đồng thời hai bộ đo dùng chung cụm.

## 2. Chạy đúng hai lần

Dùng đường dẫn mới ngoài Git. Mỗi tên cấu hình được đưa vào lệnh **một lần**, framework tự chạy hai lượt. Mọi bước tải dữ liệu qua Internet đều nằm ngoài workload. Chỉ WebHDFS nội bộ, API Docker và lưu trữ tạm được dùng trong khi đo. Nếu dừng đột ngột, giữ lại dữ liệu thô và ghi nhận phần thiếu. Không đổi tên báo cáo để âm thầm đo lần thứ ba.

~~~powershell
$out = "data_artifacts/phase1_reproduction"
& $python -u -m scripts.phase1_storage local small day hour jsonl orc hdfs-1-rf1 hdfs-3-rf1 hdfs-3-rf2 hdfs-3-rf3 --results "$out/raw"
if ($LASTEXITCODE -ne 0) { throw "Kiểm tra báo cáo thô trước khi tiếp tục" }
& $python -m scripts.phase1_evidence --folder $out
& $python -m scripts.phase1_summary --folder $out
& $python -m scripts.phase1_plots --results $out
~~~

[Runner](../../scripts/phase1_storage.py) kiểm tra checksum, làm nóng thư viện bằng một dòng mỗi codec và đo tuần tự. [Adapter HDFS](../../scripts/phase1_hdfs.py) điều chỉnh số DataNode qua Compose, chỉ định RF trên từng lệnh tạo file, đối chiếu vị trí block và spaceConsumed trước khi thử lỗi. Mỗi lượt dừng một DataNode chứa tệp đầu tiên rồi khởi động lại chính container đó. Khi phát sinh lỗi hãy kiểm tra trạng thái container và nhật ký trước khi dọn. Các node khác của Docker không thuộc phạm vi thử nghiệm.

Sau khi thu đủ kết quả, gỡ riêng cụm thử (việc này xóa block tạm). Khôi phục trạng thái crawler trước phép đo nếu đã tạm dừng riêng cho thử nghiệm.

~~~powershell
docker compose -p a2phase1 -f infra/phase1/compose.yaml down
~~~

## 3. Đọc và kiểm tra đầu ra

- `raw/<case>.json` lưu cặp lượt từ framework Phase 0.2 gồm hợp đồng, trạng thái, hash đầu vào và đầu ra, số đo, trung bình và độ lệch tuyệt đối. Thư mục client của HDFS trống nên không dùng initial_bytes, final_bytes và delta_bytes trong tệp này để ước tính dung lượng HDFS.
- `raw/<case>-1.json` và `-2.json` lưu phép đo riêng từng thao tác, dung lượng, I/O và lỗi node. service_start_s là thời gian kiểm tra hoặc điều chỉnh cụm một lần trước cặp, được ghi chung vào cả hai tệp. Không cộng hai lần hoặc xem là thời gian khởi động nguội.
- [Bảng dài](summary.csv) dùng một dòng cho mỗi cấu hình và chỉ số. Hai cột cuối lần lượt là trung bình số học và |lượt 1 − lượt 2|. Không gộp thành một điểm tổng. Để trống ô thiếu. [Script tổng hợp](../../scripts/phase1_summary.py) từ chối hai đầu ra khác nhau hoặc không khớp local. [Script biểu đồ](../../scripts/phase1_plots.py) đọc trực tiếp hai bản ghi chi tiết.
- `bulk` đo nạp lịch sử, `append` đo tổng thời gian ghi gia tăng, `full`, `stream`, `batch` lần lượt đo đọc hết, cửa sổ 4 giờ, 72 giờ. MB = 10⁶ byte. MB/s dùng số byte mã hóa thực đi qua adapter. rows/s khi đọc cửa sổ chỉ đếm dòng thỏa điều kiện. Thời gian quét gồm giải mã và lọc. Không suy từ MB/s đơn lẻ ra hiệu quả loại tệp.
- `p50_ms`, `p95_ms`, `p99_ms` là độ trễ hoàn tất nhóm ghi, gán cho từng dòng của nhóm. Chỉ 11 nhóm nên đuôi phân bố rất thô. `completed_by_600s` đếm dòng mới đã ghi xong. `processing_s` còn gồm nạp lịch sử, kiểm tra hash, truy vấn và các bước đo bổ sung. `articles_per_s` của framework chia số dòng mới cho toàn bộ thời gian này. Dùng append_rows_s để so ghi thuần.
- CPU và đỉnh RSS của client theo cây tiến trình, lấy mẫu mỗi 0,2 giây. cluster_cpu_s đo phần CPU container, cluster_memory là chênh lệch bộ nhớ và cluster_memory_end là tổng cuối giai đoạn bình thường, không phải đỉnh. client_read/write_bytes là bộ đếm I/O tiến trình, host_disk_* và host_net_* là toàn máy, có nhiễu nền. cluster_rx/tx và cluster_disk_* lấy từ Docker, cộng tất cả node, có thể gồm lưu lượng nội cụm và cache. Không cộng số host với container.
- Với thử lỗi, `detect_s` bắt đầu khi lệnh stop hoàn tất. `restart_s`, `replication_restored_s` và `recovery_s` cùng tính từ lúc gọi start, lần lượt tới khi node đăng ký, đủ vị trí block theo NameNode và kiểm tra xong nội dung. Không cộng các mốc lồng nhau. `copies_down` có thể còn vị trí node chết trong metadata. Dùng rows_down và intact_down để đánh giá khả năng đọc thực tế.

## 4. Phục hồi khi gián đoạn đặc thù

Nếu và chỉ nếu lượt small đầu tiên bị ngắt giữa phần ghi lịch sử, báo cáo small.json còn rỗng, chưa có small-1.json và thư mục tạm còn nguyên tiền tố tệp hoàn chỉnh, có thể dùng `--resume-small <thư-mục-tạm-cũ>` với duy nhất cấu hình small và cùng --results. Runner kiểm tra từng dòng đã ghi và liên kết lại tệp trên cùng ổ đĩa, chỉ ghi phần còn thiếu. Thời gian ghi phần còn lại là bulk_remaining_s. Thời gian toàn lượt, CPU, RSS và I/O của đoạn bị gián đoạn không đủ để lấy trung bình. Không dùng tùy chọn này khi chạy mới.
