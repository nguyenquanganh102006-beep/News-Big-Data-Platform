# Phase 6 · analytics-v3-02

V?ng ch?nh th?c ho?n t?t l?c 15h46 ng?y 28/12/2026. B?n c?u h?nh ??t 30/30 l??t m?i c?u h?nh. Ba l?n th? l?i g?m m?t l?n Docker kh?ng ph?n gi?i ???c t?n MongoDB v? hai l?n ClickHouse ch?a c? b?ng system.part_log. T?t c? l??t b? gi?n ?o?n ?? ???c ch?y l?i t? checkpoint. Ch? s? merge ?? tr?ng khi b?ng log ch?a c?.

DuckDB ??ng ??u theo tr?ng s? ?? xu?t v?i 79,58 ?i?m, ti?p theo l? MongoDB (71,43), ClickHouse (60,35) v? Parquet + Polars (26,80). Xem [x?p h?ng v? ph?n t?ch ?? nh?y](ranking_v3.json), [t?i nguy?n host](stack.csv) v? [d? b?o ban ??u](forecast.csv).


139 lượt lưu, gồm 3 lượt lỗi. 52/52 ô đã bắt đầu có đủ lượt đo đạt.

[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)

CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. CV là độ lệch chuẩn tổng thể chia trung bình. Chỉ báo P99 khi có từ 1000 mẫu thành công trên từng phép thống kê.

![Mean of run P95 (ms)](latency.svg)
![Successful requests/s](throughput.svg)
![Mean peak measured RAM (MiB)](resources.svg)
![Scaling • mean of run P95 (ms)](scaling.svg)
![Mean P95 commit to verified visibility (ms)](freshness.svg)
