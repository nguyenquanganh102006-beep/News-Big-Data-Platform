# B3 và B5 trên HDFS RF2

Mỗi lượt khởi tạo 32 bài thật và 2 bài kiểm soát, rồi nhận dồn 128 bài thật và 2 bài kiểm soát. Batch chỉ đối soát 34 bài khởi tạo. Mỗi chế độ có một lượt đạt, chưa đủ để ước lượng biến động giữa các lần chạy.

Tốc độ tính từ lúc gửi đến commit Gold cuối. P95 tính từ Bronze đến khi Analytics thấy bài. CPU và RAM là đỉnh quan sát qua Docker trong lượt đo, có thể bỏ lỡ đỉnh giữa các mẫu.

| Chế độ | Bài/s | P95 (s) | CPU (lõi) | RAM (GiB) | Batch (s) | Commit stream khi chạy chung | Mẫu gốc |
|---|---:|---:|---:|---:|---:|---:|---|
| control | 4.25 | 34.51 | 3.53 | 3.33 | — | — | [JSON](control.json.gz) |
| B3 | 5.02 | 28.86 | 3.28 | 3.63 | 5.92 | 18 | [JSON](B3.json.gz) |
| B5-1 | 3.91 | 37.81 | 3.26 | 3.35 | 5.16 | 16 | [JSON](B5-1.json.gz) |
| B5-4 | 5.02 | 30.59 | 4.09 | 3.54 | 5.42 | 27 | [JSON](B5-4.json.gz) |
| B5-8 | 4.74 | 35.71 | 4.20 | 3.50 | 5.18 | 28 | [JSON](B5-8.json.gz) |

So với streaming riêng, tốc độ ghi khi chạy thêm batch thay đổi +18.31% trên toàn đợt.

Chỉ tính truy vấn Q1, Q2, Q3, Q8 bắt đầu và kết thúc trong khoảng batch và stream cùng hoạt động. Một lượt đọc bị trễ nếu revision trả về thấp hơn revision Gold ngay trước truy vấn.

| Máy khách | Giây đo | Thành công | Lỗi | QPS | P95 (ms) | Đọc trễ |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 5.16 | 163 | 0 | 31.57 | 116.34 | 100.0% |
| 4 | 5.42 | 285 | 0 | 52.59 | 196.67 | 100.0% |
| 8 | 5.18 | 313 | 0 | 60.41 | 263.53 | 100.0% |

B5-1 thiếu 1 mẫu Docker. Mẫu thiếu được lưu là null và không dùng để tính đỉnh CPU/RAM.

B5-8 thiếu 1 mẫu Docker. Mẫu thiếu được lưu là null và không dùng để tính đỉnh CPU/RAM.

Xem [số liệu và checksum](summary.json). Các tệp nén lưu mốc commit, thời điểm quan sát, mẫu tài nguyên và truy vấn trong khoảng đo. Đã loại nội dung và mã bài báo.
