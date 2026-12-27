# Tiến độ Phase 3 · Streaming

**Đang chạy · 60/215 lượt đạt (27.9%) · còn 155 lượt**

Cập nhật 18:12:40 ngày 27/12/2026 giờ Việt Nam. Đã đối chiếu 3,661/10,030 tin phát lại. Có 0 lần thử lỗi.

Đang đo `S2-B3-rate-3.4722-1-8e6f9a7ceab1`.

Dự kiến kết thúc đo khoảng **18:56 ngày 27/12**. Ước tính theo nhịp hoàn tất B1–B6, có thể thay đổi khi khởi động lại JVM hoặc thử lại.

## Lượt đạt theo công nghệ

| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | Tổng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| S0 Python tuần tự | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S1 Python đa tiến trình | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S2 Quix Streams | 3/3 | 2/4 | 3/6 | 0/6 | 0/6 | 0/16 | 0/2 | 8/43 |
| S3 Spark | 3/3 | 0/4 | 0/6 | 0/6 | 0/6 | 0/16 | 0/2 | 3/43 |
| S4 Flink | 3/3 | 0/4 | 0/6 | 0/6 | 0/6 | 0/16 | 0/2 | 3/43 |
| Tổng | 15/15 | 6/20 | 9/30 | 6/30 | 6/30 | 16/80 | 2/10 | 60/215 |

B0 giữ ba lượt đã hoàn tất. B1–B6 chạy hai lượt cho mỗi kịch bản trên mỗi engine. Không tính pilot, làm nóng hoặc lần thử lỗi vào số lượt đạt.

B0 Tính đúng · B1 Nhịp crawl · B2 Gửi dồn · B3 Tăng tốc độ · B4 Lịch sử · B5 Phục hồi · B6 Tài nguyên

## Năm lượt vừa ghi nhận

| Giờ | Engine | Nhóm | Kịch bản | Lần | Kết quả |
|---|---|---|---|---:|---|
| 18:12:20 | S2 | B2 | burst-100 | 1 | completed |
| 18:12:00 | S2 | B2 | burst-50 | 1 | completed |
| 18:11:50 | S2 | B2 | burst-10 | 1 | completed |
| 18:11:47 | S2 | B1 | accelerated-100000x | 1 | completed |
| 18:11:13 | S2 | B1 | trace | 1 | completed |

[Kết quả thô](../results/official/) · [Phương pháp đo](../README.md)

Bản cục bộ cập nhật mỗi 15 giây khi trình theo dõi đang chạy. GitHub hiển thị lần push gần nhất.
