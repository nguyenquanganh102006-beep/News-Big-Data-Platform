# Tiến độ Phase 3 · Streaming

**Chưa đủ lượt đo · 224/265 lượt đạt (84.5%) · còn 41 lượt**

Cập nhật 19:12:16 ngày 27/12/2026 giờ Việt Nam. Đã đối chiếu 10,210/29,630 tin phát lại. Có 0 lần thử lỗi.

Bộ gốc **215/215** · B4 mở rộng **9/20** · B7 **0/30**.

Phần mở rộng còn khoảng 394 phút đo, chưa tính dựng state, thử tích hợp, chẩn đoán và chạy lại. Ước lượng từng kịch bản dùng thời gian đã đo nếu có.

## Lượt đạt theo công nghệ

| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | B7 | Tổng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| S0 Python tuần tự | 3/3 | 4/4 | 6/6 | 6/6 | 8/10 | 16/16 | 2/2 | 0/6 | 45/53 |
| S1 Python đa tiến trình | 3/3 | 4/4 | 6/6 | 6/6 | 8/10 | 16/16 | 2/2 | 0/6 | 45/53 |
| S2 Quix Streams | 3/3 | 4/4 | 6/6 | 6/6 | 8/10 | 16/16 | 2/2 | 0/6 | 45/53 |
| S3 Spark | 3/3 | 4/4 | 6/6 | 6/6 | 8/10 | 16/16 | 2/2 | 0/6 | 45/53 |
| S4 Flink | 3/3 | 4/4 | 6/6 | 6/6 | 7/10 | 16/16 | 2/2 | 0/6 | 44/53 |
| Tổng | 15/15 | 20/20 | 30/30 | 30/30 | 39/50 | 80/80 | 10/10 | 0/30 | 224/265 |

B0 giữ ba lượt đã hoàn tất. B1–B7 chạy hai lượt cho mỗi kịch bản trên mỗi engine. Không tính pilot, làm nóng hoặc lần thử lỗi vào số lượt đạt.

B0 Tính đúng · B1 Nhịp crawl · B2 Gửi dồn · B3 Tăng tốc độ · B4 Lịch sử · B5 Phục hồi · B6 Tài nguyên · B7 Tải 120 giây

## Năm lượt vừa ghi nhận

| Giờ | Engine | Nhóm | Kịch bản | Lần | Kết quả |
|---|---|---|---|---:|---|
| 19:11:53 | S3 | B4 | history-5000 | 2 | completed |
| 19:11:05 | S2 | B4 | history-5000 | 2 | completed |
| 19:10:29 | S1 | B4 | history-5000 | 2 | completed |
| 19:09:51 | S0 | B4 | history-5000 | 2 | completed |
| 19:09:14 | S4 | B4 | history-5000 | 1 | completed |

[Kết quả gốc](../results/official/) · [Mở rộng](../results/extension/) · [Phương pháp đo](../README.md)

Bản cục bộ cập nhật mỗi 15 giây khi trình theo dõi đang chạy. GitHub hiển thị lần push gần nhất.
