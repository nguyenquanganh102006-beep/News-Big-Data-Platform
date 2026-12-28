# Phase 6 · analytics-v3-02

Tại thời điểm xuất báo cáo, B0 đã đạt 1/5 công nghệ. Trino 476 + MongoDB (AN4) đạt 31/31 yêu cầu. Tổng thời gian lượt này là 109,11 giây, gồm 29,63 giây khởi động. Chưa có số liệu pilot hoặc xếp hạng.

Docker chờ `/v1/info` trả về `starting=false` trước khi chạy client. Do cấu hình thay đổi, bốn kết quả đạt từ [phiên trước](../analytics-v3-01/report.md) được giữ riêng.

[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)

CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. CV là độ lệch chuẩn tổng thể chia trung bình. Chỉ báo P99 khi có từ 1000 mẫu thành công trên từng phép thống kê.
