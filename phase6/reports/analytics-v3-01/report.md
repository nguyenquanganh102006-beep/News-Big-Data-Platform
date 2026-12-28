# Phase 6 · analytics-v3-01

Vòng B0 có 4/5 công nghệ đạt (AN0–AN3). Hai lần khởi tạo AN4 đều gặp `SERVER_STARTING_UP` trước khi đo truy vấn. Phiên dừng trước pilot.

[Phiên tiếp theo](../analytics-v3-02/report.md) dùng kiểm tra khởi động Trino mới. Kết quả hai phiên được lưu riêng.

[Lượt đo](runs.csv) · [Theo query](queries.csv) · [Cập nhật](updates.csv) · [Biến thiên](stability.csv)

CSV ghi số yêu cầu làm nóng và giữ cả lượt lỗi. Biểu đồ chỉ gồm ô đủ lượt đạt, loại warm-up và vòng correctness. Mỗi thanh ghi engine, vòng, kịch bản, số client, tập và phạm vi. So sánh trong cùng điều kiện. RAM v3 là đỉnh quan sát đồng thời của toàn stack. Dữ liệu cũ chỉ có client được ghi nhãn riêng. QPS của từng query dùng mẫu số là thời gian cả lượt. CV là độ lệch chuẩn tổng thể chia trung bình. Chỉ báo P99 khi có từ 1000 mẫu thành công trên từng phép thống kê.
