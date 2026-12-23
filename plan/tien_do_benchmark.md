# Tiến độ benchmark kiến trúc

**Tạm dừng lúc 21 giờ 24 ngày 23/12/2026.** Lượt Polars và Kafka với giới hạn 16 tin ở vòng 4 đã đo xong nhưng chưa hoàn tất đối chiếu, nên chưa tính vào 27 lượt đạt.

[Đọc báo cáo tổng hợp P0–P8](../docs/bao_cao_benchmark_kien_truc.md)

## P7 · Kiểm tra tương tác · 27/40 lượt đạt

Mỗi lượt chạy 1.000 tin ở tốc độ 5 tin/giây. Giới hạn lô là số tin tối đa mỗi lần đọc. Chỉ tính khi đã kiểm tra Silver, Gold, dữ liệu phục vụ, dashboard và đóng dịch vụ thử nghiệm.

| Xử lý | Hàng đợi | Giới hạn lô | Vòng 1 | Vòng 2 | Vòng 3 | Vòng 4 | Vòng 5 |
|---|---|---:|---|---|---|---|---|
| Polars | Kafka | 16 | Đạt | Đạt | Đạt | Tạm dừng khi đối chiếu | — |
| Polars | Kafka | 512 | Đạt | Đạt | Đạt | — | — |
| Polars | Redis | 16 | Đạt | Đạt | Đạt | Đạt | — |
| Polars | Redis | 512 | Đạt | Đạt | Đạt | Đạt | — |
| Spark | Kafka | 16 | Đạt | Đạt | Đạt | — | — |
| Spark | Kafka | 512 | Đạt | Đạt | Đạt | — | — |
| Spark | Redis | 16 | Đạt | Đạt | Đạt | Đạt | — |
| Spark | Redis | 512 | Đạt | Đạt | Đạt | — | — |

## P6 · Phát lại lịch sử cùng tin mới

**30/30 lượt đạt kiểm tra (100%)** · 5/5 vòng đã đối chiếu · 0 lượt chưa xong.

Đã đối chiếu đủ 5 vòng

Các lượt đã đạt dùng tổng cộng 13 giờ 44 phút xử lý. Có 30,000/30,000 lượt tin mất hơn 60 giây để hiển thị. Tất cả lượt đã kiểm tra có cùng mã băm kết quả cuối.

### Thời gian xử lý từng lượt, tính bằng phút

| Kịch bản | Vòng 1 | Vòng 2 | Vòng 3 | Vòng 4 | Vòng 5 |
|---|---:|---:|---:|---:|---:|
| Batch · tin mới | 24.3 | 17.1 | 17.7 | 18.5 | 18.0 |
| Kappa · tin mới | 51.9 | 45.0 | 45.8 | 42.9 | 45.3 |
| Lambda · tin mới | 48.6 | 42.3 | 48.8 | 49.8 | 58.7 |
| Batch · trùng lịch sử | 16.5 | 17.4 | 18.2 | 20.0 | 18.2 |
| Kappa · trùng lịch sử | 15.8 | 15.4 | 18.6 | 17.2 | 17.8 |
| Lambda · trùng lịch sử | 14.7 | 14.6 | 15.2 | 15.4 | 14.4 |

Mỗi lượt nạp lại lịch sử và nhận 1.000 tin ở tốc độ 5 tin/giây. Nhóm tin mới tách 1.000 tin khỏi 238.106 tin lịch sử rồi đưa lại trong lúc phát. Nhóm trùng giữ đủ lịch sử và phát lại 1.000 tin đã có. Batch công bố một lần. Kappa và Lambda công bố sau lịch sử, sau 512 tin và khi nhận đủ 1.000 tin. Khi dữ liệu thay đổi, bước dựng Silver và Gold chạy lại. Các lượt dùng chung máy nên chạy lần lượt.

## Toàn bộ kế hoạch

| Mục | Đã kiểm tra | Còn lại |
|---|---|---|
| P0 | Đóng băng dữ liệu, mã và đối chứng A2 | Kiểm tra mã băm khi chạy |
| P1 | Bộ xử lý, 5 cặp chạy toàn lịch sử, cửa sổ ghép sự kiện | Kiểm chứng tương tác với kho và hàng đợi |
| P2 | Lưu cục bộ, HDFS và định dạng | Kiểm tra cùng bộ xử lý thay thế |
| P3 | SQL, NoSQL, đồ thị và phục hồi giao dịch | Kiểm tra đường ghi Gold hoàn chỉnh |
| P4 | Kafka và Redis, 75 lượt tổng hợp | Kiểm tra kích thước lô và tồn đọng |
| P5 | Truy vấn W6, tìm kiếm và bộ nhớ đệm | Rà công nghệ còn thiếu |
| P6 | 30/30 lượt phát lại hỗn hợp | Đánh giá độ trễ, sửa sai và phục hồi |
| P7 | AppTest W3 đã chạy, còn 5 vụ chưa khớp tỉnh ở mỗi kho | Kiểm chứng tổ hợp, lỗi và phục hồi |
| P8 | Chưa chuyển luồng | Canary dữ liệu mới, rollback và giám sát |

Hai bảng đo P6 và P7 lấy từ nhật ký và Docker. Các mục khác là tổng hợp ngày 23/12/2026. Tỷ lệ P6 chỉ tính cho phép đo phát lại hỗn hợp.

[Kế hoạch](benchmark_kien_truc_theo_vai_tro.md) · [Đánh giá từng vai trò](../docs/benchmark_decisions_2026_12_23.md) · [Báo cáo chi tiết](../docs/benchmark_progress_2026_12_22.md)

Lệnh cập nhật từ thư mục dự án là `python benchmark/watch_progress.py --watch`. Bộ theo dõi đọc lại mỗi phút và tự kết thúc khi các hàng đợi được theo dõi đã hoàn tất.
