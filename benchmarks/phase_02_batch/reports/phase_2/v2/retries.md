# Kiểm tra lại bảy lượt hết RAM

**Cả 7/7 lượt hoàn tất khi gỡ giới hạn bộ nhớ riêng của container Batch.** Tất cả khớp SHA-256 đầu vào, số dòng xử lý từng bước và toàn bộ kết quả nghiệp vụ B0 của cùng tải. Khi giữ 5 GiB, cả bảy lần thử lại vẫn hết RAM. Mức 6 GiB được thử trên ba lượt trước khi chuyển sang gỡ giới hạn, hai lượt đạt.

| Lượt | Thử lại 5 GiB | Thử 6 GiB | Không đặt trần riêng |
|---|---|---|---|
| B1-extreme-1 | [OOM](retry/raw/B1-extreme-1.json) | [201,81 s · 5,22 GiB](retry6/raw/B1-extreme-1.json) | [195,01 s · 5,53 GiB](unlimited/raw/B1-extreme-1.json) |
| B1-extreme-2 | [OOM](retry/raw/B1-extreme-2.json) | — | [200,85 s · 5,45 GiB](unlimited/raw/B1-extreme-2.json) |
| B1-high-1 | [OOM](retry/raw/B1-high-1.json) | [OOM](retry6/raw/B1-high-1.json) | [128,41 s · 6,27 GiB](unlimited/raw/B1-high-1.json) |
| B1-high-2 | [OOM](retry/raw/B1-high-2.json) | — | [122,26 s · 6,23 GiB](unlimited/raw/B1-high-2.json) |
| B2-extreme-1 | [OOM](retry/raw/B2-extreme-1.json) | — | [203,28 s · 5,58 GiB](unlimited/raw/B2-extreme-1.json) |
| B2-high-1 | [OOM](retry/raw/B2-high-1.json) | [131,97 s · 5,85 GiB](retry6/raw/B2-high-1.json) | [128,13 s · 5,88 GiB](unlimited/raw/B2-high-1.json) |
| B2-high-2 | [OOM](retry/raw/B2-high-2.json) | — | [139,51 s · 5,86 GiB](unlimited/raw/B2-high-2.json) |

Mỗi ô ghi giây xử lý và RAM đỉnh lấy mẫu, nhấn vào để xem JSON. Dấu — là chưa chạy ở mức đó. [Bảng CSV](retries.csv) giữ riêng từng lần. Thử nạp HDFS ban đầu của B1 High nhận [HTTP 404](retry/setup_failures/B1-high-1.json) trước khi đo. Đã lưu lỗi riêng rồi nạp lại thành công.

Cấu hình không đặt trần vẫn dùng 4 CPU và bốn worker, chia sẻ 7,61 GiB bộ nhớ máy ảo Docker với HDFS và các tiến trình hệ thống. Cgroup báo cả `memory.max` và `memory.swap.max` bằng `max`. Số đo working set không bao gồm toàn bộ page cache hoặc dung lượng swap. B1 High dùng tới 6,27 GiB, vượt mức 6 GiB từng bị dừng. Không suy ra một mức RAM tối thiểu chung từ từng lần chạy.

Các lượt này chỉ đo khả năng hoàn tất lại bảy trường hợp đã thất bại. Không cộng dồn vào [32 lượt chính thức](report.md) hoặc so tốc độ với B0 và B3 dưới ngân sách khác. B2 Extreme chỉ có một lượt được thử lại vì lần thứ hai trong vòng chính thức đã đạt.

## Tái lập

Dùng cụm và snapshot theo [README](../README.md), giữ nguyên các JSON chính thức. Lệnh sau lọc đúng các lượt gốc có cờ OOM, bỏ qua kết quả đã có trong thư mục đích. Dùng checkout có thư mục kết quả thử lại trống để đo từ đầu. Tùy chọn `--retry-6g` áp dụng cho cả danh sách nếu không dừng sớm. Mỗi lệnh chạy riêng theo thứ tự.

```powershell
python -m scripts.phase2_v2 --retry-oom
python -m scripts.phase2_v2 --retry-unlimited
python -m scripts.phase2_retries
python -m scripts.phase2_progress
```
