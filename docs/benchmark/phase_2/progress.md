# Tiến độ Phase 2 · Batch A2

Cập nhật lúc 16:58:52 ngày 27/12/2026 (UTC+7).

**V2 đã ghi nhận 32/32 lượt (100.0%).** 25 lượt khớp B0 lần 1 cùng tải, 7 lượt hết RAM, 0 lượt lỗi khác hoặc chưa xác minh. Còn 0 lượt chưa có kết quả.

| Tải | Bài khử trùng | B0 | B1 | B2 | B3 |
|---|---:|---|---|---|---|
| Normal | 12287 | [71,35](v2/raw/B0-normal-1.json) / [61,09](v2/raw/B0-normal-2.json) | [65,87](v2/raw/B1-normal-1.json) / [61,60](v2/raw/B1-normal-2.json) | [94,53](v2/raw/B2-normal-1.json) / [81,03](v2/raw/B2-normal-2.json) | [67,38](v2/raw/B3-normal-1.json) / [73,82](v2/raw/B3-normal-2.json) |
| Backlog Stress | 9538 | [50,55](v2/raw/B0-stress-1.json) / [49,27](v2/raw/B0-stress-2.json) | [50,48](v2/raw/B1-stress-1.json) / [50,78](v2/raw/B1-stress-2.json) | [69,00](v2/raw/B2-stress-1.json) / [64,06](v2/raw/B2-stress-2.json) | [62,29](v2/raw/B3-stress-1.json) / [54,61](v2/raw/B3-stress-2.json) |
| High Load | 22662 | [162,13](v2/raw/B0-high-1.json) / [118,77](v2/raw/B0-high-2.json) | [OOM](v2/raw/B1-high-1.json) / [OOM](v2/raw/B1-high-2.json) | [OOM](v2/raw/B2-high-1.json) / [OOM](v2/raw/B2-high-2.json) | [211,97](v2/raw/B3-high-1.json) / [127,68](v2/raw/B3-high-2.json) |
| Extreme Load | 62015 | [197,85](v2/raw/B0-extreme-1.json) / [194,05](v2/raw/B0-extreme-2.json) | [OOM](v2/raw/B1-extreme-1.json) / [OOM](v2/raw/B1-extreme-2.json) | [OOM](v2/raw/B2-extreme-1.json) / [217,53](v2/raw/B2-extreme-2.json) | [200,51](v2/raw/B3-extreme-1.json) / [203,56](v2/raw/B3-extreme-2.json) |

Mỗi ô ghi lượt 1 / lượt 2 theo giây xử lý, chưa cộng khởi tạo. Nhấn vào số để mở JSON. OOM là hết bộ nhớ dưới hạn mức 5 GiB. Lượt lỗi vẫn được tính vào tiến độ. Kết luận so sánh cần đủ hai lượt hợp lệ và hai lượt B0 khớp nhau.

B0 dùng Python và Polars. B1 dùng bốn tiến trình worker. B2 dùng Spark local[4]. B3 dùng Hadoop MapReduce cục bộ với bốn mapper và một reducer.

## Mốc bàn giao

- [x] [Vòng gốc](report.md) đủ 16/16 lượt, lưu riêng.
- [x] [Kiểm kê Bronze](workload.md) và [khóa bốn bộ đầu vào](extended/manifest.json).
- [x] Dựng bốn trạng thái sau Streaming, chỉ chạy Batch khi đo.
- [x] Normal đã ghi nhận 8/8 lượt.
- [x] Backlog Stress đã ghi nhận 8/8 lượt.
- [x] High Load đã ghi nhận 8/8 lượt.
- [x] Extreme Load đã ghi nhận 8/8 lượt.
- [x] [Đối chiếu kết quả](v2/correctness.md).
- [x] [Tổng hợp CSV](v2/summary.csv).
- [x] [Biểu đồ quy mô](v2/scale.png).
- [x] [Báo cáo và lựa chọn công nghệ](v2/report.md).

## Thử lại các lượt hết RAM

[Kết quả riêng theo mức RAM](v2/retries.md). Giữ nguyên 32 lượt chính thức.

- 5 GiB có 0/7 lượt khớp B0.
- 6 GiB có 2/3 lượt khớp B0.
- Không đặt trần RAM riêng có 7/7 lượt khớp B0.

Tạo lại từ thư mục gốc bằng `python -m scripts.phase2_progress`. Tệp trên GitHub phản ánh lần push gần nhất.
