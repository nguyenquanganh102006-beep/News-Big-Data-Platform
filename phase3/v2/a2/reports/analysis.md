# Đối chiếu Streaming A2 · V2

**Đạt 15/265 lượt chính thức.** Pilot, kiểm tra biên, phục hồi thử và lần thử lỗi được tách riêng. Chỉ sử dụng lượt đúng, đúng cấu hình khóa và có đủ số liệu cho phép tính. Dấu — là chưa có số đo. P95 tính trên từng tin của cùng kịch bản. P99 chỉ báo cáo từ 100 mẫu.

[Theo lượt](runs.csv) · [Kiểm tra](checks.csv) · [Tổng hợp](summary.csv) · [Theo tải](benchmarks.csv) · [Đối chiếu V1](comparison.csv)

## Kết quả theo nhóm

### B0 · Tính đúng

| Tải | Engine | Lượt | Tin/lượt | Tin/s | P95 ms | Lõi TB | Đỉnh MiB |
|---|---|---:|---:|---:|---:|---:|---:|
| cross | S0 | 3 | 19,00 | 3,47 | 5455,84 | 1,61 | 1399,33 |
| cross | S1 | 3 | 19,00 | 2,90 | 6998,68 | 3,09 | 3630,09 |
| cross | S2 | 3 | 19,00 | 2,48 | 11523,84 | 1,59 | 2483,10 |
| cross | S3 | 3 | 19,00 | 2,45 | 7740,88 | 1,81 | 2581,59 |
| cross | S4 | 3 | 19,00 | 3,13 | 10960,58 | 1,87 | 2543,04 |

### B1 · Nhịp crawl

Chưa có lượt đạt.

### B2 · Tin dồn

Chưa có lượt đạt.

### B3 · Tốc độ ngắn

Chưa có lượt đạt.

### B4 · Lịch sử

Chưa có lượt đạt.

### B5 · Phục hồi

Chưa có lượt đạt.

### B6 · Chờ tin

Chưa có lượt đạt.

### B7 · Tải liên tục

Chưa có lượt đạt.

## Thời gian công đoạn

Trung vị theo tin, đơn vị ms. Chỉ tính tin có số đo. Các bước có thể chạy đồng thời. Tổng trung vị không đại diện cho độ trễ đầu cuối.

| Tải | Engine | queue | processing | normalize | identity | journal | filter | extract | retrieve | score | gold | silver | commit | recovery |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|

## So với V1

V2 bỏ khử trùng nội dung trực tuyến, tăng giới hạn từ 4 lên 8 lõi và thay cách thực thi từng engine. Không thể quy toàn bộ thay đổi cho một yếu tố. So sánh mô tả theo nhóm tải, không dùng kết quả V1 làm chuẩn đúng nghiệp vụ. V1 còn thiếu một số lượt tải liên tục. [CSV](comparison.csv) ghi số lượt và các chỉ số từng nhóm.

| Engine | Phiên bản | Lượt trace | Tin/s | P95 ms | Lõi TB | RAM đỉnh MiB |
|---|---|---:|---:|---:|---:|---:|
| S0 | V1 | 2 | 1,70 | 4786,98 | 0,41 | 1506,33 |
| S1 | V1 | 2 | 1,70 | 7323,82 | 0,49 | 2169,68 |
| S2 | V1 | 2 | 1,70 | 4905,26 | 0,41 | 1634,14 |
| S3 | V1 | 2 | 1,60 | 10602,65 | 0,75 | 2240,45 |
| S4 | V1 | 2 | 1,69 | 7020,45 | 0,54 | 2059,43 |

## Dịch vụ dùng chung

Đo độc lập bằng Docker stats trong thời gian các lượt chính thức. Mỗi mẫu HDFS cần đủ NameNode và ba DataNode. Không cộng các dịch vụ này vào tài nguyên của engine.

[Mẫu](infrastructure.csv)

| Dịch vụ | Mẫu | Lõi TB | RAM TB MiB | RAM đỉnh MiB |
|---|---:|---:|---:|---:|
| kafka | 25 | 0,04 | 483,27 | 504,30 |
| hdfs | 25 | 0,07 | 1097,96 | 1120,70 |

## Độ nhạy lựa chọn

Đủ 53 lượt mỗi engine mới xét điểm. Chi phí thấp được điểm cao theo min–max, bằng nhau nhận 100. Các tiêu chí gồm P95 trace, trung bình điểm CPU giây/tin trace và RAM rỗi, trung vị thời gian phục hồi, tỷ lệ P95 lịch sử 20.000/50, P95 đợt 100 tin, mức B7 Stable cao nhất cả hai lượt chia cho 10 và độ đơn giản. B3 là thử ngắn, không tính lại vào điểm. Điểm đơn giản giảm 20 trên 100 cho mỗi phụ thuộc ngoài pipeline cơ sở. Không suy rộng khả năng duy trì sau 120 giây hoặc lên cụm nhiều máy.

| Góc nhìn | latency | resources | fault | state | burst | throughput | simplicity |
|---|---:|---:|---:|---:|---:|---:|---:|
| current | 30 | 25 | 20 | 10 | 10 | 5 | 0 |
| heavy | 10 | 15 | 15 | 15 | 15 | 30 | 0 |
| efficient | 15 | 30 | 15 | 5 | 5 | 5 | 25 |

Chưa có ít nhất hai cấu hình đủ số liệu để so sánh điểm.
