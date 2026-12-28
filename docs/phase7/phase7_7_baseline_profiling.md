# Phase 7.7.0 · Đo lại hệ thống tích hợp

Ngày 28/12/2026, chạy một lượt từ revision 0, queue rỗng, không chạy Batch. Dùng mã nghiệp vụ d2d0e46 với instrumentation 5ea0e33, JAR SHA-256 `c29d1544f900c9d802193060afc0ea66180f78749c9457c4609ef25083469ddb`. Job Flink ca23bc3adb91e945354be34fd6347799, một slot, worker Python 0,75 lõi và 768 MiB. [Quy trình](phase7_7_benchmark_methodology.md) · [Run JSON](phase77/baseline01/run.json) · [Đối chiếu Gold](phase77/baseline01/oracle.json).

**Kết quả đo** — 1.000 khóa, 1.000 quan sát, 1.000 commit, 1.000 ACK, 1.000 lần hiện qua API, không redelivery. Tốc độ tới timestamp của commit cuối là 1,254 bài/s. Từ bắt đầu ghi Bronze đến khi xác nhận hàng đợi rỗng mất 807,179 s. API tổng quan có 1.405 mẫu, P95 109,32 ms. Từ đầu đợt tới API thấy bài có P50/P95/P99 lần lượt 370,02 / 759,18 / 790,97 s. Từ timestamp Gold tới API có P95 2,53 s và P99 20,38 s. Thời gian này bao gồm trễ polling. Không ngoại suy tốc độ duy trì từ một đợt dồn.

## Xếp hạng chi phí worker tuần tự

Mẫu số là 781,41 giây trong worker. Thời gian CPU chỉ tính thread gọi. Các dòng đã tách phần lồng nhau.

| Hạng | Bước | Wall (s) | CPU thread (s) | Tỷ trọng |
|---:|---|---:|---:|---:|
| 1 | Dựng và nạp DuckDB tạm | 287,78 | 126,33 | 36,83% |
| 2 | Chuẩn hóa | 119,34 | 61,26 | 15,27% |
| 3 | Ghi manifest Silver | 97,02 | 10,26 | 12,42% |
| 4 | Ghi shard Silver | 95,55 | 9,99 | 12,23% |
| 5 | Tạo đặc trưng, gồm lọc và trích xuất | 68,23 | 30,34 | 8,73% |
| 6 | Chạy kernel Gold | 60,72 | 37,45 | 7,77% |
| 7 | So sánh thay đổi | 25,62 | 25,29 | 3,28% |
| 8 | Transaction Gold | 11,37 | 2,56 | 1,45% |
| 9 | Đọc snapshot | 9,39 | 4,10 | 1,20% |
| 10 | Mã hóa ORC Silver | 0,69 | 0,68 | 0,09% |

Mỗi bài đều dựng database tạm dù chỉ có 20 bài tai nạn. Tổng cộng đọc 28.723 document, 174.146.815 byte BSON. Ghi 1.000 shard nhỏ kèm 1.000 manifest. HTTP mất 783,98 giây gồm cả worker, phần chênh chỉ 2,57 giây. Do đó ưu tiên giảm công việc lặp, chồng lấn ghi Silver và giảm số shard. Relay quét manifest mất 207,30 giây cộng dồn trên tiến trình riêng. RabbitMQ chờ P95 642,49 giây khi dồn tin. Không cộng các khoảng này vào worker.

Docker stats ghi nhận đỉnh 3,65 lõi và 2,79 GiB working set. Bộ đếm Docker SDK 162 mẫu ghi nhận 3,53 lõi, 2,78 GiB và xấp xỉ 1,409 CPU-giây/bài trên toàn stack, không có OOM được ghi nhận. Thời điểm lấy mẫu khác nhau. NameNode và RabbitMQ có thời gian throttling tích lũy 635,27 và 512,44 giây theo cgroup. Bộ đếm có thể cộng dồn nhiều thread. Một checkpoint bị hủy lúc 12:21:30 UTC vì source chưa sẵn sàng, trước khi bắt đầu đo lúc 12:21:44 UTC. Có chạy kiểm thử nhẹ trên host trong lúc đo.

## Kiểm tra

Phát lại ChangeSet khớp sáu collection ở revision 1000. Kết quả có 13 sự kiện, 13 liên kết, 7 bài chờ duyệt, 608 bài đánh dấu đến muộn. 21 lượt lấy thân bài thành công, một video thiếu thân bài. Đây là mốc so sánh, chưa kết luận speedup. Cần kiểm tra riêng các khác biệt do nội dung web và watermark.

[Dữ liệu từng bước](phase77/baseline01/stages.jsonl.gz) · [Mẫu tài nguyên](phase77/baseline01/resources.jsonl.gz) · [Thời điểm quan sát](phase77/baseline01/visibility.jsonl.gz)
