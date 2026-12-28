# Nạp dữ liệu lịch sử — Batch v4

Cập nhật 2026-12-28T16:35:34+00:00 · **Đang xử lý Batch v4**

Giai đoạn **7 ngày** · Phạm vi UTC 2026-12-21 → 2026-12-27 · Ngày xử lý **2026-12-21** · Đã xác nhận **1/936 ngày có dữ liệu**.

MongoDB `phase7_live` · Revision Gold **1** · Revision API **1**.

| Kiểm kê Bronze | Số lượng |
|---|---:|
| Dòng vật lý local + HDFS cũ | 2.564.695 |
| Dòng vật lý local | 2.563.285 |
| Dòng hợp lệ | 1.443.858 |
| Bài hợp lệ duy nhất | 1.381.302 |
| Có / thiếu thân bài | 828.210 / 553.092 |
| Nguồn Việt / Anh | 50 / 256 |
| Bài Việt / Anh | 470.087 / 911.215 |
| Ngày đăng UTC | 1997-08-31 → 2026-12-27 |

Đã kiểm tra 103 manifest HDFS tại `/a2`. Loại 1.410 dòng gồm 1.000 dòng benchmark RSS, 120 dòng pilot C03 lặp lại và 290 dòng thử nghiệm. Namespace `/a2_live` ban đầu trống. Không cộng lại dữ liệu local đã nhập vào HDFS.

| Tiến độ | Số lượng |
|---|---:|
| Dòng đầu vào của ngày đã xác nhận | 15.081 |
| Khóa bài theo ngày đã xử lý | 15.081 |
| Khóa bài theo ngày chưa xử lý | 1.366.221 |
| Bài duy nhất trong catalog | 15.081 |
| Bài đã phân loại | 15.081 |
| Bài tai nạn, kể cả bản trùng | 72 |
| Bài trùng L1 | 5 |
| Bài có bản ghi trích xuất | 72 |
| Bài đưa vào L2 | 67 |
| Bài đã gắn sự kiện / chờ duyệt | 18 / 49 |
| **Vụ tai nạn Canonical Gold** | **18** |

Mỗi ngày đã xác nhận chỉ tính một lần, kể cả khi đối soát lại. Số đếm MongoDB phản ánh snapshot đã commit, có thể đi trước bước xác nhận ngày.

Chạy `--no-enrich` với nội dung sẵn có. Tin thiếu thân bài có thể bị bỏ sót hoặc thiếu thông tin khi trích xuất.

## Vận hành

- Batch dùng CPU 99.62% và RAM 1.534GiB / 3.125GiB (đang dùng / giới hạn).
- Thời gian từ lúc bắt đầu 0:09:00.
- Tốc độ thực tế 27.93 khóa bài/giây. Dự kiến hoàn tất 2026-12-29T06:10:54+00:00.
- Ước tính dùng các ngày đã xác nhận và thời gian thực trôi qua. Tốc độ có thể thay đổi khi đối soát biên hoặc kho sự kiện lớn hơn.
- Lượt thử lại 2. Số lỗi ghi nhận 2.
- 2026-12-28T16:28:01.829713+00:00 — OutOfMemoryException. Chi tiết trong status.json trên máy.
- 2026-12-28T16:31:30.036668+00:00 — BulkWriteError. Chi tiết trong status.json trên máy.

Dữ liệu theo ngày và số liệu máy đọc được lưu cục bộ tại `data_artifacts/phase7/historical_backfill/`.
