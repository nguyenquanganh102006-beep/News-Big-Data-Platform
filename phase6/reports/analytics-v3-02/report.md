# Phase 6 · analytics-v3-02

Ngày 28/12/2026, cả bốn cấu hình đạt B0 (4/4) và pilot (12/12). Không ghi nhận lỗi trong 16 lượt này. Trino đã được rút khỏi phạm vi khi đang chạy pilot. Các phép đo của Trino vẫn nằm trong lịch sử cục bộ và không được cộng vào các bảng dưới đây.

| Cấu hình | B0 | Pilot | Dự báo cho 30 lượt chính thức |
|---|---:|---:|---:|
| MongoDB | 1/1 | 3/3 | 29,80 phút |
| Parquet + Polars | 1/1 | 3/3 | 56,16 phút |
| DuckDB | 1/1 | 3/3 | 13,68 phút |
| ClickHouse | 1/1 | 3/3 | 19,22 phút |

**Vòng chính thức chưa chạy.** [Dự báo chi tiết](forecast.csv) cho 120 lượt là khoảng 1 giờ 59 phút. Mô hình ngoại suy tuyến tính từ tập S cho M và L, dùng kết quả 4 người dùng làm cơ sở cho tải đồng thời. Thời gian thực tế còn phụ thuộc vào dọn Docker, chờ tài nguyên và thử lại. Chưa dùng pilot để xếp hạng.

[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)

CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. CV là độ lệch chuẩn tổng thể chia trung bình. Chỉ báo P99 khi có từ 1000 mẫu thành công trên từng phép thống kê.

![Mean of run P95 (ms)](latency.svg)
![Successful requests/s](throughput.svg)
![Mean peak measured RAM (MiB)](resources.svg)
![Scaling • mean of run P95 (ms)](scaling.svg)
![Mean P95 commit to verified visibility (ms)](freshness.svg)
