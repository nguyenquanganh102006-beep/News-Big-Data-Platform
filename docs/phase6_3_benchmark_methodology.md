# Phase 6.3 · Phương pháp v3

[Tiến độ](phase6_progress.md) · [Ma trận v3](../phase6/reports/matrix_v3.csv) · [Trọng số và quota](phase6_resources_scoring.md) · [Lệnh](../phase6/README.md)

Phạm vi từ ngày 28/12/2026 gồm MongoDB (AN0), Parquet + Polars (AN1), DuckDB (AN2) và ClickHouse (AN3). Trino (AN4) được rút theo quyết định của chủ dự án vì thời gian chạy dài. Các lượt AN4 trước đó chỉ dùng để tra cứu lịch sử. Không dùng chúng để tính tiến độ, dự báo hoặc xếp hạng.

[Kết quả B0 và pilot của phiên analytics-v3-02](../phase6/reports/analytics-v3-02/report.md) gồm 16 lượt đạt và dự báo cho 120 lượt chính thức.

## Workload và ranh giới đo

~~~mermaid
flowchart LR
  A[Khởi động stack] --> B[Nạp dataset và lập oracle]
  B --> C[Warm-up tùy ô]
  C --> D[Host chốt CPU RAM I/O]
  D --> E[Query hoặc trace]
  E --> F[Host chốt cuối]
  F --> G[Quan sát nền 1 giây]
  G --> H[Kiểm kết quả và lưu checkpoint]
~~~

| Nhóm | Cách đo mỗi ứng viên |
|---|---|
| B0 | 31 mục reference v2 trên S, AQ0 đối chiếu bảng, kiểu và khóa, AQ8 kiểm 12 chuyển trạng thái kể cả replay. Giữ B3 và C7 nghiệp vụ ở trạng thái hoãn. |
| B1 | S, truy vấn Q2 đầu tiên sau nạp ở tiến trình và dịch vụ mới. Không xóa OS cache. Báo riêng startup và nạp. |
| B2 | S, 400 yêu cầu warm, dùng luôn làm mốc S của B4. |
| B3 | S, 1/4/8 người dùng, mỗi ô 400 yêu cầu dashboard. |
| B4 | M và L mỗi bộ 400 yêu cầu cùng mix với S. XL chỉ khi duyệt stress. |
| B5 | Một trace AQ8 và hai đợt sửa 10 và 250 vụ theo khóa. Đo diff, Gold commit, truyền, publish và thời gian đến khi thấy kết quả. |
| B6 | 4 người đọc, 10 yêu cầu mỗi lần thay đổi trong 12 bước, Q1/Q3/Q4/Q7. Đối chiếu theo watermark từng phản hồi. |
| B7 | AN1–AN3 dựng lại từ nguồn, kiểm sáu bảng. AN0 chỉ đo provisioning và setup. Rebuild của AN0 ghi NOT_APPLICABLE, loại khỏi điểm. |

Q1–Q9 gồm tổng quan, chuỗi thời gian, địa lý, mức nghiêm trọng, nhiều chiều, nguồn, tìm kiếm, chi tiết và chất lượng. H2 dùng cả tập điều kiện. Q10 được thể hiện bằng trace cập nhật. Giữ thứ tự theo seed 62026 và băm tham số từng lượt. Đối chiếu oracle ngoài thời gian đo hiệu năng. Các lần đọc Q1 và Q8 sau commit thuộc phép đo visibility, gồm kiểm chi tiết hai ID để phát hiện correction không đổi số vụ. Đây là cận trên thời gian thấy dữ liệu. Trace một writer không mô phỏng hàng đợi CDC bị nghẽn. Đọc giữ snapshot cũ hợp lệ được ghi nhận stale khi yêu cầu bắt đầu sau commit mà còn thấy revision cũ.

## Số lượt

| Giai đoạn | Ô | Lượt khởi động và đo | Warm-up trong lượt | Yêu cầu logic |
|---|---:|---:|---:|---:|
| Correctness (B0) | 4 | 4 | 0 | 124 |
| Pilot | 12 | 12 | 8 | 1.204 |
| Official | 40 | 120 | 84 | 30.285 |
| Stress tùy chọn | 4 | 12 | 12 | 4.800 |

Ba giai đoạn chính gồm 56 ô, 136 lần tạo stack mới, 92 lượt làm nóng trong tiến trình và 31.613 yêu cầu. Một trace hoặc một rebuild tính là một yêu cầu. Ba lượt provisioning của AN0 không có yêu cầu rebuild. Không cộng warm-up, probe nội bộ hay retry vào số yêu cầu. Warm-up chạy mỗi biến thể một lần. Từng lượt reset nguồn, dịch vụ và revision. Mỗi ô chính thức đo 3 lần. Báo P99 từ 1.000 mẫu hợp lệ trong cùng nhóm, để trống nếu thiếu. Hệ thống yêu cầu dự phòng 16 GiB đĩa trước khi chạy.

Pilot mỗi engine đo 100 yêu cầu warm, 200 yêu cầu với 4 người dùng và một trace B5. Công cụ pilot ước lượng từ wall time host, nạp, số yêu cầu và hệ số tăng số vụ. Mô hình dùng người dùng mức 4 làm đại diện và chưa tính teardown, retry, phi tuyến I/O, khác biệt cold hoặc nghẽn. Xem độ ổn định trước khi duyệt, tăng mẫu bằng phiên mới nếu cần. Mã phê duyệt gắn với khóa cấu hình và bằng chứng B0, pilot.

## Kiểm soát rủi ro

Không chạy chung Phase 5. Giới hạn 8 CPU và 5 GiB cả stack, không GPU. Đọc CPU seconds từ hai biên, cộng RAM đồng thời. Đọc số liệu nền một giây chưa bao quát mọi compaction. Mức đỉnh giữa hai mẫu vẫn có thể bị bỏ qua. Phí truyền client và xử lý hybrid nằm trong latency. Network I/O là tổng theo container nên có thể gồm hai đầu của cùng lượt gửi. Byte BSON khác byte trên dây. Write amplification ở Parquet là byte file ghi chia byte BSON nhận nếu có. Các engine khác dùng bộ đếm I/O toàn ô và để trống tỷ lệ khi không tách được.

Dừng khi thiếu telemetry cần thiết, sai dữ liệu, timeout hay thay đổi khóa phiên. Giữ lịch sử thất bại, không chọn lượt nhanh nhất. Không tự cấp quyền official. Không có xếp hạng khi chưa đủ dữ liệu.
