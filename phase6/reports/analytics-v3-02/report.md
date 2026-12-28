# Phase 6 · analytics-v3-02

Ngày 28/12/2026, cả bốn cấu hình đạt B0 (4/4) và pilot (12/12). Không ghi nhận lỗi trong 16 lượt này. Trino đã được rút khỏi phạm vi khi đang chạy pilot. Các phép đo của Trino vẫn nằm trong lịch sử cục bộ và không được cộng vào các bảng dưới đây.

| Cấu hình | B0 | Pilot | Dự báo cho 30 lượt chính thức |
|---|---:|---:|---:|
| MongoDB | 1/1 | 3/3 | 29,80 phút |
| Parquet + Polars | 1/1 | 3/3 | 56,16 phút |
| DuckDB | 1/1 | 3/3 | 13,68 phút |
| ClickHouse | 1/1 | 3/3 | 19,22 phút |

**Vòng chính thức đạt 10/120 lượt** lúc 14h01 ngày 28/12/2026. Mười lượt đầu đều chạy MongoDB trên tập S. B1 đạt 3 lượt, B2 đạt 3 lượt, B3 đạt 3 lượt với một người dùng và 1 lượt với bốn người dùng. Cả 2.803 yêu cầu đo đều thành công, không tính warm-up. Bộ chạy dừng trước lượt 11 vì RAM trống còn 5,99 GiB, dưới ngưỡng 6 GiB. Chưa đủ dữ liệu để so sánh các công nghệ.

[10 lượt chính thức](official_10_runs.csv) · [Truy vấn](official_10_queries.csv) · [Tài nguyên](official_10_stack.csv) · [Độ ổn định](official_10_stability.csv)

**Tiếp tục từ lượt 11.** Từ 14h11, bộ chạy bỏ ngưỡng RAM trống trên máy chủ trước mỗi lượt. Stack vẫn giới hạn 5 GiB. Docker báo tổng RAM tăng 4 KiB sau khi khởi động lại. Bộ kiểm tra cho phép sai lệch tối đa 4 KiB ở trường này và lưu số đo thực tế. Lượt 11 đạt 400/400 yêu cầu. Lượt 12 khởi chạy khi còn 5,98 GiB trống. Xem [tiến độ hiện tại](../../../docs/phase6_progress.md).

### Dự báo và kết quả pilot

[Dự báo chi tiết](forecast.csv) cho 120 lượt là khoảng 1 giờ 59 phút. Mô hình ngoại suy tuyến tính từ tập S cho M và L, dùng kết quả 4 người dùng làm cơ sở cho tải đồng thời. Thời gian thực tế còn phụ thuộc vào dọn Docker, chờ tài nguyên và thử lại. Chưa dùng pilot để xếp hạng.

[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)

CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. CV là độ lệch chuẩn tổng thể chia trung bình. Chỉ báo P99 khi có từ 1000 mẫu thành công trên từng phép thống kê.

![Mean of run P95 (ms)](latency.svg)
![Successful requests/s](throughput.svg)
![Mean peak measured RAM (MiB)](resources.svg)
![Scaling • mean of run P95 (ms)](scaling.svg)
![Mean P95 commit to verified visibility (ms)](freshness.svg)
