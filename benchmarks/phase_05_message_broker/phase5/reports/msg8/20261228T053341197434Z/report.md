# Phase 5 · msg8

| Cấu hình | Q0 đạt | Official đạt, gồm khởi động | Đủ bộ |
|---|---|---:|---|
| kafka-baseline | S,M,L | 76/76 | Đủ |
| kafka-durable | S,M,L | 76/76 | Đủ |
| rabbitmq-durable | S,M,L | 76/76 | Đủ |
| redis-baseline | S,M,L | 76/76 | Đủ |
| redis-durable | S,M,L | 76/76 | Đủ |
| redpanda-durable | S,M,L | 76/76 | Đủ |

Chỉ tổng hợp nhóm đã qua Q0 S, M, L, đủ khởi động và ba lượt đo, hoặc hai lượt Q6. Mỗi công việc dùng lần thử mới nhất kể cả khi lỗi. Không gộp profile. Biểu đồ dùng trung bình từng lượt, kể cả phân vị độ trễ. Đồ thị backlog giữ từng lượt riêng. N/A biểu thị thiếu số đo. Chưa kết luận về lựa chọn kiến trúc hay tích hợp A2.

[Lịch sử từng lần thử](attempts.csv) · [Thống kê từng nhóm](summary.csv)

## Lượt lỗi

- `redis-durable/official/Q6-backlog_restart-S-1-p5-180f5b2d4b4b4ad0a5377ad05aaf142f.json` (đã thử lại)
- `redis-durable/official/Q6-backlog_restart-S-2-p5-fb4fed5c74b7497aa36738f8704d2f2e.json` (đã thử lại)
- `redis-durable/official/Q6-backlog_restart-S-2-p5-c28f5aa0776646c9b47ed4416c6c3b07.json` (đã thử lại)

![Q1 · Thông lượng gửi được xác nhận](01.png)

![Q2 · Thông lượng đọc và xác nhận](02.png)

![Q3 · Độ trễ đến khi nhận và xác nhận](03.png)

![Q3 · Thông lượng và độ trễ P99](04.png)

![Q4 · Số bản tin chờ theo thời gian](05.png)

![Q5 · Mở rộng số consumer](06.png)

![Q3 stress · Chi phí CPU và RAM](07.png)

![Q6 · Thời gian phục hồi](08.png)

![Q0 và Q6 · Độ tin cậy](09.png)
