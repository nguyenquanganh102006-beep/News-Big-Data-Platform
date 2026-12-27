# Tiến độ Phase 3 · Streaming

**Đang chạy · 95/215 lượt đạt (44.2%) · còn 120 lượt**

Cập nhật 18:23:25 ngày 27/12/2026 giờ Việt Nam. Đã đối chiếu 5,020/10,030 tin phát lại. Có 0 lần thử lỗi.

Đang đo `S4-B1-trace-1-eb59f32efb3c`.

Dự kiến kết thúc đo khoảng **18:58 ngày 27/12**. Ước tính theo nhịp hoàn tất B1–B6, có thể thay đổi khi khởi động lại JVM hoặc thử lại.

## Lượt đạt theo công nghệ

| Engine | B0 | B1 | B2 | B3 | B4 | B5 | B6 | Tổng |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| S0 Python tuần tự | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S1 Python đa tiến trình | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S2 Quix Streams | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S3 Spark | 3/3 | 2/4 | 3/6 | 3/6 | 3/6 | 8/16 | 1/2 | 23/43 |
| S4 Flink | 3/3 | 0/4 | 0/6 | 0/6 | 0/6 | 0/16 | 0/2 | 3/43 |
| Tổng | 15/15 | 8/20 | 12/30 | 12/30 | 12/30 | 32/80 | 4/10 | 95/215 |

B0 giữ ba lượt đã hoàn tất. B1–B6 chạy hai lượt cho mỗi kịch bản trên mỗi engine. Không tính pilot, làm nóng hoặc lần thử lỗi vào số lượt đạt.

B0 Tính đúng · B1 Nhịp crawl · B2 Gửi dồn · B3 Tăng tốc độ · B4 Lịch sử · B5 Phục hồi · B6 Tài nguyên

## Năm lượt vừa ghi nhận

| Giờ | Engine | Nhóm | Kịch bản | Lần | Kết quả |
|---|---|---|---|---:|---|
| 18:22:44 | S3 | B6 | idle | 1 | completed |
| 18:22:13 | S3 | B5 | F6 | 1 | completed |
| 18:22:05 | S3 | B5 | F5 | 1 | completed |
| 18:21:56 | S3 | B5 | F4 | 1 | completed |
| 18:21:49 | S3 | B5 | F3 | 1 | completed |

[Kết quả thô](../results/official/) · [Phương pháp đo](../README.md)

Bản cục bộ cập nhật mỗi 15 giây khi trình theo dõi đang chạy. GitHub hiển thị lần push gần nhất.
