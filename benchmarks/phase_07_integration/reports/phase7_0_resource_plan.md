# Kế hoạch tài nguyên trên máy 16 CPU, 16 GB RAM

## Bằng chứng và giới hạn suy luận

| Phase | Số liệu dùng để lập kế hoạch | Ý nghĩa |
|---|---|---|
| 1 | Benchmark xác nhận RF2 chạy 1 NameNode và 3 DataNode, mỗi container giới hạn 640 MiB và 1 CPU. | Có mốc khởi động cho HDFS. RF2 làm tăng dung lượng replica và I/O ghi, chi phí đồng thời trên profile C là UNVERIFIED. [Kết quả](../../phase_01_storage/reports/phase_1_final/report.md) |
| 2 | Python + Polars đạt 8/8 lượt trong giới hạn 4 CPU và 5 GiB. Tải High ghi nhận trung bình 4,50 GiB RAM đỉnh và 145,33 giây CPU. | Batch cạnh streaming bắt đầu với lô nhỏ hơn workload benchmark và backfill theo lịch. Không dùng quota 5 GiB làm mặc định. [Kết quả](../../phase_02_batch/reports/phase_2/v2/report.md) |
| 3 | S4 Flink đạt 53/53. Trong CSV tổng hợp, 26 nhóm S4 có `ram_peak` từ 1.491 đến 3.385 MiB. | Bộ đo gồm stack V2 theo kịch bản. Quota JobManager/TaskManager bên dưới là thiết kế thử nghiệm, còn phải đo overhead riêng. [CSV](../../phase_03_streaming/phase3/v2/a2/reports/benchmarks.csv) |
| 4 | CSV có 107 lượt MongoDB official đạt với `memory_peak_bytes` từ 542 đến 3.640 MiB quy đổi. Các nhóm có cấu hình tài nguyên và tải khác nhau. | MongoDB online bắt đầu với 1.024 MiB để kiểm tra tải thấp. Phải đo cùng kích thước trang, mức song song và profile C, do có tải benchmark đòi RAM cao hơn. [CSV](../../phase_04_database/phase4/reports/20261228T022318878479Z/runs.csv) |
| 5 | 79 phép đo RabbitMQ Durable đạt có `broker_memory_peak_bytes` từ 91 đến 619 MiB theo báo cáo `msg8`. | Mốc cho RabbitMQ Streams độc lập. Pin retention theo backlog và đo lại khi lưu lượng ghi đồng thời. [CSV](../../phase_05_message_broker/phase5/reports/msg8/20261228T053341197434Z/attempts.csv) |
| 6 | 30 lượt AN2 official đạt, đỉnh stack quan sát từ 522 đến 2.427 MiB. | Quota production thấp hơn đỉnh các tải đo, cần giới hạn đồng thời và đo spill/query riêng. [CSV](../../phase_06_analytics/phase6/reports/analytics-v3-02/runs.csv) |

## Quota khởi đầu

Mỗi ô profile là CPU / RAM container tính bằng MiB. `—` nghĩa là tắt. RAM dự kiến là dải lập kế hoạch, chưa phải kết quả đo Phase 7. Trong profile C, chỉ có một batch worker. Các con số của DataNode áp dụng cho từng container.

| Service | Profile A | Profile B | Profile C | RAM dự kiến MiB | Disk/volume | Parallelism | Lịch |
|---|---:|---:|---:|---:|---|---|---|---|
| HDFS NameNode | 0,5 / 512 | 0,75 / 640 | 0,75 / 640 | 350–550 | Named volume metadata, theo dõi fsimage/edit log | 1 | Luôn chạy |
| HDFS DataNode ×3 | 0,5 / 512 | 0,75 / 640 | 0,75 / 640 | 350–600 mỗi node | PVC/volume riêng từng node, ba replica | 3 node, giới hạn luồng copy lúc gộp tệp | Luôn chạy |
| RabbitMQ | 0,5 / 512 | 0,75 / 768 | 0,75 / 768 | 250–650 | Volume stream logs theo retention và backlog | 1 broker, phân vùng logic theo connector được duyệt | Luôn chạy |
| Flink JobManager | 0,5 / 512 | 0,75 / 768 | 0,75 / 768 | 400–700 | Metadata/log nhỏ, checkpoint lưu bền trên HDFS | 1 | Luôn chạy |
| Flink TaskManager và xử lý nhẹ | 1 / 1.024 | 2,5 / 2.048 | 2,5 / 2.048 | 900–1.900 | Thư mục state tạm và checkpoint có quota | 1 slot ở A, tối đa 2 slot ở B/C | Luôn chạy |
| MongoDB replica set | 0,75 / 768 | 1,25 / 1.024 | 1,25 / 1.024 | 600–950 | Mongo data, journal, oplog và snapshot backup | 1 replica thành viên ban đầu, pool ghi nhỏ | Luôn chạy |
| Python + Polars batch | 1 / 768 khi dùng | — | 2,5 / 2.560 | 1.500–2.450 ở C | Quota staging, cache và output tạm ngay trước publish | 1 worker, tối đa 2 luồng Polars ban đầu | Theo lịch |
| DuckDB analytics | 0,75 / 768 | 1,5 / 1.536 | 1,25 / 1.280 | 650–1.200 | File projection/WAL, thư mục spill, chỗ cho rebuild | 1 writer, 1 luồng truy vấn ở C | Luôn chạy |
| Crawler | 0,25 / 192 | 0,5 / 256 | 0,5 / 256 | 100–230 | Spool có giới hạn, raw đã publish trên HDFS | RSS theo nguồn với giới hạn HTTP đồng thời | Theo lịch |
| Serving API, Analytics API, Dashboard | 0,5 / 384 | 0,75 / 512 | 0,75 / 512 | 200–480 gộp | Log xoay vòng, giới hạn log lỗi payload | Tối đa 2 tiến trình HTTP, 1 dashboard nhỏ ở B/C | Luôn chạy ở B/C |
| **Tổng trần** | **7,25 / 6.976** nếu bật batch | **11 / 9.472** | **13,25 / 11.776** | Đo peak đồng thời từ cgroup tổng | Tổng dung lượng tính riêng bên dưới | Giới hạn CPU và RAM xác minh bằng Compose inspect | |

Quota gồm crawler, API và dashboard. Profile A dùng fixture, một slot Flink và đủ ba DataNode để kiểm tra topology RF2. Có thể chạy từng ca phát triển với cả bộ dịch vụ phục vụ, gọi batch ngắn theo yêu cầu. Profile B phục vụ luồng thật sau khi qua smoke. Profile C điều phối batch và streaming song song với checkpoint, dung lượng staging và spill đều bị giới hạn. Giới hạn bộ nhớ DuckDB phải chừa khoảng trống cho Python, Arrow, unmanaged allocation và cache. Giới hạn tương tự cho heap Flink, native/managed memory và WiredTiger.

Máy đo trước đây báo Docker Desktop khoảng 7,61 GiB RAM tổng. Profile A phù hợp về tổng trần danh nghĩa và vẫn cần đo overhead. B/C cần chạy smoke với cap WSL có chủ đích, hoặc giảm profile trước khi áp dụng. Với host 16 GiB, quota C khoảng 11,5 GiB để lại khoảng 4,5 GiB danh nghĩa cho Windows, overhead WSL và cache. Mốc này không đảm bảo máy đang có IDE/tác vụ nền còn đủ RAM. Phải đo tổng RSS/cgroup/WSL và kiểm tra native memory, cache và paging thực tế. Ưu tiên hạ song song truy vấn và batch, chia cửa sổ xử lý theo partition có đủ context L1/L2, hoãn backfill hoặc chạy batch nặng ngoài giờ tải cao. Triển khai profile C chỉ khi smoke chứng minh ba thành phần streaming, serving và analytics vẫn hoạt động khi batch dùng hết ngân sách. Trường hợp batch cần vượt 2.560 MiB, dừng để xem lại chia lô và lịch trước khi tăng giới hạn. Trần 5 GiB trong benchmark Phase 6 là điều kiện thực nghiệm, không phải quota từng engine production.

## Disk, xác minh và điều kiện vận hành

- Đo byte ORC nén theo ngày để dự báo lưu giữ. Đĩa dữ liệu HDFS tối thiểu cần khoảng 2 lần byte logic namespace tại RF2, cộng checksum, staging compaction, snapshot/trash nếu bật và checkpoint. Trong lúc compaction giữ đồng thời nguồn và đầu ra. Đo bằng HDFS content summary và dung lượng volume trên host.
- RabbitMQ dùng retention đủ cho thời gian mất dịch vụ, lag và replay; payload tham chiếu Bronze giúp giảm log. Tách phần dành cho MongoDB data, journal/oplog, snapshot; DuckDB cần chỗ cho file hiện tại, rebuild song song, WAL và spill; reserve thêm dung lượng cho ảnh Docker và host.
- Tách volume DataNode bảo vệ khỏi lỗi một container/volume đơn lẻ khi node còn lại đáp ứng. RF2 trên cùng máy dùng chung ổ vật lý và phụ thuộc một NameNode. Sao lưu ngoại vi là điều kiện phục hồi khi mất máy hoặc ổ đĩa. Sau khi mất một DataNode, có thể đọc từ replica còn lại nhưng chỉ có hai node khả dụng; HDFS có thể tái tạo bản sao trên hai node còn hoạt động nếu đủ dung lượng. Mức ghi tối thiểu khi degraded là OPEN DECISION.
- Trước khi chạy thử tích hợp, ghi giới hạn Docker/WSL, dung lượng host, dung lượng từng volume, bộ nhớ JVM và topology. Chạy fixtures theo profile A, kiểm tra B trong tải thường, rồi chạy C với batch và dashboard cùng lúc. Gate thiết kế gồm không OOM, không kéo dài paging, streaming backlog thoát theo SLO được duyệt, không thiếu checkpoint và đủ headroom trên host. CPU trung bình, p95/p99 latency, RAM đỉnh đồng thời, disk I/O, spill và lag sẽ được đo ở Phase 7.5–7.6.
- **UNVERIFIED** Cả ba profile và các mức RAM dự kiến chưa chạy trên stack production. **OPEN DECISION** Chốt giới hạn Docker/WSL, dung lượng đĩa dành riêng, thời hạn lưu giữ, ngưỡng backlog, thời gian batch được phép chạy và SLO freshness ở 7.1 sau smoke.
