# Nạp dữ liệu lịch sử — Batch v4

Cập nhật 2026-12-28T16:18:13+00:00 · **Batch không chạy. Trạng thái cuối — Chờ checkpoint đầu tiên**

Giai đoạn **Đang chuẩn bị** · Phạm vi UTC — · Ngày xử lý **—** · Đã xác nhận **0/— ngày có dữ liệu**.

MongoDB `phase7_live` · Revision Gold **0** · Revision API **0**.

| Kiểm kê Bronze | Số lượng |
|---|---:|
| Dòng vật lý local + HDFS cũ | — |
| Dòng vật lý local | — |
| Dòng hợp lệ | — |
| Bài hợp lệ duy nhất | — |
| Có / thiếu thân bài | — / — |
| Nguồn Việt / Anh | — / — |
| Bài Việt / Anh | — / — |
| Ngày đăng UTC | — → — |

Đã kiểm tra 103 manifest HDFS tại `/a2`. Loại 1.410 dòng gồm 1.000 dòng benchmark RSS, 120 dòng pilot C03 lặp lại và 290 dòng thử nghiệm. Namespace `/a2_live` ban đầu trống. Không cộng lại dữ liệu local đã nhập vào HDFS.

| Tiến độ | Số lượng |
|---|---:|
| Dòng đầu vào của ngày đã xác nhận | 0 |
| Khóa bài theo ngày đã xử lý | 0 |
| Khóa bài theo ngày chưa xử lý | — |
| Bài duy nhất trong catalog | 0 |
| Bài đã phân loại | 0 |
| Bài tai nạn, kể cả bản trùng | 0 |
| Bài trùng L1 | 0 |
| Bài có bản ghi trích xuất | 0 |
| Bài đưa vào L2 | 0 |
| Bài đã gắn sự kiện / chờ duyệt | 0 / 0 |
| **Vụ tai nạn Canonical Gold** | **0** |

Mỗi ngày đã xác nhận chỉ tính một lần, kể cả khi đối soát lại. Số đếm MongoDB phản ánh snapshot đã commit, có thể đi trước bước xác nhận ngày.

Chạy `--no-enrich` với nội dung sẵn có. Tin thiếu thân bài có thể bị bỏ sót hoặc thiếu thông tin khi trích xuất.

## Vận hành

- Batch dùng CPU — và RAM — (đang dùng / giới hạn).
- Thời gian từ lúc bắt đầu —.
- Tốc độ thực tế — khóa bài/giây. Dự kiến hoàn tất chưa đủ dữ liệu.
- Ước tính dùng các ngày đã xác nhận và thời gian thực trôi qua. Tốc độ có thể thay đổi khi đối soát biên hoặc kho sự kiện lớn hơn.
- Lượt thử lại 0. Số lỗi ghi nhận 0.

Đang kiểm kê 42.816 tệp. Đã đọc 2.255.011 dòng vật lý, trong đó 1.151.433 dòng hợp lệ trước gộp URL. Chưa tính là đã xử lý Batch.

Dữ liệu theo ngày và số liệu máy đọc được lưu cục bộ tại `data_artifacts/phase7/historical_backfill/`.
