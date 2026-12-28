# Tiến độ Phase 6 · Analytics

Cập nhật **13:19:43 · 28/12/2026** · Giờ Việt Nam

**Chờ tài nguyên hoặc điều kiện chạy** · phiên `analytics-v3-02` · cập nhật 13:19:43 28/12/2026 (giờ Việt Nam)

Vòng tự động đạt **1/20** lượt, còn 19 lượt trước khi lập dự báo.

**B0 1/5 · pilot 0/15 · chính thức 0/150**. Lỗi và timeout đã ghi nhận **0**.

Thông báo điều phối · WAITING_FOR_EXECUTION: RAM free 5.44 GiB < 6 GiB

### Dữ liệu v3

| Tập | Vụ | Bài Gold | Dòng Silver | Trạng thái |
|---|---:|---:|---:|---|
| S | 1.496 | 3.228 | 238.106 | Đã tạo, chờ kiểm tra |
| M | 5.000 | 10.788 | 795.808 | Đã tạo, chờ kiểm tra |
| L | 15.000 | 32.365 | 2.387.425 | Đã tạo, chờ kiểm tra |

### Từng công nghệ

| Công nghệ | B0 | Pilot | Chính thức | Lỗi / timeout |
|---|---:|---:|---:|---:|
| AN0 · MongoDB | 0/1 | 0/3 | 0/30 | 0 |
| AN1 · Parquet + Polars | 0/1 | 0/3 | 0/30 | 0 |
| AN2 · DuckDB | 0/1 | 0/3 | 0/30 | 0 |
| AN3 · ClickHouse | 0/1 | 0/3 | 0/30 | 0 |
| AN4 · Trino + MongoDB | 1/1 | 0/3 | 0/30 | 0 |

### Tiến độ từng kịch bản

| Kịch bản | Tập | Người dùng | AN0 | AN1 | AN2 | AN3 | AN4 |
|---|---|---:|---:|---:|---:|---:|---:|
| B0 · Kiểm tra 31 mục và AQ8 | S | 1 | 0/1 | 0/1 | 0/1 | 0/1 | 1/1 |
| Pilot · B2+B4 · Truy vấn nóng | S | 1 | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 |
| Pilot · B3 · Dashboard đồng thời | S | 4 | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 |
| Pilot · B5 · Đồng bộ tăng dần | S | 1 | 0/1 | 0/1 | 0/1 | 0/1 | 0/1 |
| B1 · Truy vấn đầu tiên | S | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B2+B4 · Truy vấn nóng | S | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B3 · Dashboard đồng thời | S | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B3 · Dashboard đồng thời | S | 4 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B3 · Dashboard đồng thời | S | 8 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B4 · Mở rộng dữ liệu | M | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B4 · Mở rộng dữ liệu | L | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B5 · Đồng bộ tăng dần | S | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B6 · Đọc và ghi | S | 4 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |
| B7 · Nạp lại | S | 1 | 0/3 | 0/3 | 0/3 | 0/3 | 0/3 |

B2 trên S kiêm mốc B4. B7 của AN0 và AN4 chỉ đo khởi tạo. Không cộng stress XL và các bước làm nóng.

### Dự kiến hoàn thành

Chờ đủ 15 lượt pilot để dự báo thời lượng vòng chính thức.
Bộ điều phối tự chạy đến hết pilot và lập báo cáo. Vòng chính thức cần chủ dự án duyệt.

[Tiến độ tổng thể](benchmark_progress.md) · [Ma trận](../phase6/reports/matrix_v3.csv)
