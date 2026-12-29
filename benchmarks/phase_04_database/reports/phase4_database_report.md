# Phase 4 · Tình trạng triển khai Gold

**Ngày 27/12/2026 · Đã chuẩn bị mã và dữ liệu. Chưa có kết quả hiệu năng database.**

## Phần đã xác minh

| Hạng mục | Bằng chứng |
|---|---|
| Nguồn | Snapshot bilingual-reviewed-silver ngày 01/12/2026, mã 20261201_101702_b5297a0d |
| Bronze | Kiểm kê Phase 0.1 có 2.404.214 dòng vật lý gồm 931.869 dòng discovery, 1.418.382 URL hợp lệ phân biệt. Có các đợt nhập sau snapshot. |
| Silver | 238.106 bài từ 260 nguồn. File trích xuất có 3.321 dòng, loại 93 dòng đã đánh dấu trùng, còn 3.228 bài tai nạn. |
| Dữ liệu đã khóa | 2.501 bài tiếng Anh và 727 bài tiếng Việt. 2.826 bài không có tỉnh, cần kiểm tra đường truy vấn NULL và điều kiện quốc gia, vùng, thành phố. |
| Canonical đã công bố | 1.496 vụ, 1.533 bài có liên kết, trung bình 1,025 bài đã gắn mỗi vụ, 1.695 bài cần duyệt. |
| Provisional đã công bố | 1.518 vụ, 1.555 bài có liên kết, 1.673 bài cần duyệt. |
| Lịch sử sửa đổi đã công bố | Mỗi kho có 1 dòng article_updates và 1 dòng article_revisions. |
| Tái lập | Hai lần chuẩn bị cho cùng SHA-256, file smoke 100 bài. [Manifest và phân phối](../phase4/manifest.json). |
| Kiểm thử | 13 kiểm thử nhẹ đạt, 1 kiểm thử tích hợp DuckDB chưa chạy. Compose qua kiểm tra cú pháp. |

Số liệu trên mô tả snapshot dự án. Tham chiếu D0 phải được dựng lại từ Silver với mã A2 hiện tại. Kết quả đó có thể khác bản bilingual đã công bố. Chưa có phân phối ứng viên thực đo của D2. Khi chạy, JSON từng lượt lưu histogram theo cửa sổ trong profile.candidate_counts, số sự kiện thực tế trong profile.lookup_events và số thao tác theo loại trong profile.write_decisions.

## Điều kiện chạy

Tại lần kiểm tra khoảng 21 giờ 12 phút giờ Việt Nam, Phase 3 đang hoạt động. Windows còn 865.402.880 byte RAM khả dụng, khoảng 825 MiB. CPU bận 34,4%, I/O đĩa khoảng 4,2 MB/s. Docker có 16 CPU logic và khoảng 7,61 GiB RAM tổng. Linux báo khoảng 5 GiB khả dụng và 512 MiB swap đang dùng. Không đủ 5 GiB RAM khả dụng trên host để vừa cấp 2 GiB vừa giữ 3 GiB dự phòng. Không có cách đo riêng ảnh hưởng ngắn hạn lên từng bước Phase 3. Bộ bảo vệ đã chặn chạy đồng thời. Không tải image, khởi động DB, tiêm lỗi hay thay đổi Phase 3.

| Ứng viên | Đã triển khai | Còn phải xác minh |
|---|---|---|
| DuckDB | Repository nhúng, SQL, Arrow, transaction | Chạy tích hợp, D0 và tải đồng thời |
| PostgreSQL | Pool, FK hoãn, JSONB, upsert, EXPLAIN ANALYZE | Khởi tạo thật, query plan, D0, D1–D6 |
| MongoDB | Replica set một nút, document tham chiếu, transaction, bulk_write | Khởi tạo thật, D0, D1–D6 |
| Cassandra | Mô hình truy vấn và CQL khảo sát | Chưa đảm bảo snapshot xuyên partition khi thay neo. Ngoài xếp hạng. |

## Cách đọc kết quả sau này

Mỗi database có 107 lượt chính thức gồm 3 kiểm tra D0 và 26 ô × 4 lượt, tính cả warm-up. D5 ghép các ô tương đương. Mỗi cấu hình chạy riêng. Máy chưa chạy smoke, pilot hoặc benchmark chính thức nên chưa có thời gian dự kiến, biểu đồ thực nghiệm hay khuyến nghị chọn database. [Lệnh chạy và tiếp tục](../phase4/README.md) · [Thiết kế](phase4_database_design.md) · [Phương pháp](phase4_benchmark_methodology.md).
