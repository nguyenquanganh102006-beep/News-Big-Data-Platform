# Phase 6.2–6.4 · Báo cáo chuẩn bị và các quyết định cần duyệt

**WAITING_FOR_EXECUTION** · Chưa chạy pilot hoặc benchmark hiệu năng. Chưa có công nghệ được chọn. Không thay đổi A2 production.

## Phạm vi đã thực hiện

| Giai đoạn | Mức xác minh | Tài liệu và bằng chứng |
|---|---|---|
| 6.0–6.1 | CORRECTNESS_VERIFIED cho bộ tham chiếu | [Changelog v2](phase6_reference_v2.md) · [31 hợp đồng](../phase6/v2/queries.json) · [checksum](../phase6/v2/expected_queries/checksums.json) |
| 6.2 | IMPLEMENTED cho 5 adapter, chờ kiểm tra tích hợp | [So sánh kiến trúc, mapping và ngân sách](phase6_2_technology_design.md) · [Tập S/M/L](phase6_datasets.md) |
| 6.3 | IMPLEMENTED cho framework, WAITING_FOR_EXECUTION cho benchmark | [Phương pháp](phase6_3_benchmark_methodology.md) · [Ma trận CSV](../phase6/reports/matrix.csv) · [Lệnh chạy và tiếp tục](../phase6/README.md) |
| 6.4 | IMPLEMENTED cho hợp đồng và adapter dashboard | [Thiết kế tích hợp](phase6_4_integration_design.md) · [11 endpoint tham chiếu](../phase6/integration/contracts.py) |

DESIGNED áp dụng cho stress XL và federation có metastore. BENCHMARK_RUNNING chỉ áp dụng khi thực sự chạy. BENCHMARK_COMPLETED cần đầy đủ lượt và kiểm tra bằng chứng. ENGINE_SELECTED cần chủ dự án chốt. INTEGRATED cần chuyển vào vận hành và xác minh đầu cuối. Chưa đạt bốn trạng thái sau.

## Dữ liệu đã kiểm tra

- [S](../phase6/datasets/manifests/S.json) có 1.496 vụ thật, 3.228 bài Gold, 1.533 quan hệ, 1.695 pending và 238.106 bài Silver. Bronze 27/12 là bảng kiểm kê khác cohort, không nối thành phễu với Gold 01/12.
- [M](../phase6/datasets/manifests/M.json) có 5.000 vụ và [L](../phase6/datasets/manifests/L.json) có 15.000 vụ mô phỏng. Các vụ và thành viên dùng khóa mới, có dịch ngày theo nhóm. Nền Silver ngoài phạm vi ghép giữ quy mô cố định. Vì bằng chứng mô phỏng đã rút gọn, M nhỏ hơn S theo byte. Chỉ dùng để thử tăng số thực thể, không dùng để suy chi phí lưu toàn văn. Đã đối chiếu tổng vụ ở các truy vấn mở rộng.
- Lưu ba bộ Parquet đã xác minh tại data_artifacts/phase6/datasets trên máy. Git chứa manifest, mã tạo và kiểm tra. XL 100.000 vụ chờ nhu cầu và xác minh tài nguyên.

## Kiểm tra tính đúng

45 kiểm thử Phase 6 đạt. Bộ v2 có 18 hàng A5 và 12 trạng thái AQ8. Giữ 29 bộ kết quả cũ. B3 và C7 được ghi [DEFERRED](../phase6/v2/deferred.json). 15 truy vấn xử lý phía client đã khớp reference trên dữ liệu S đọc tại máy, kiểm riêng với adapter đọc bảng. Không coi kết quả đó là bằng chứng đã chạy trên cả năm hệ quản trị.

| Ứng viên | Đã xác minh | Còn thiếu trước khi đo |
|---|---|---|
| AN0 MongoDB | Kiểm cấu hình tĩnh | Chạy thật Mongo, toàn catalog và cập nhật |
| AN1 Polars | Đọc lại S, 15 truy vấn nhóm/lọc tại engine, 12 bước trên mẫu một vụ | Full catalog qua Docker, đồng bộ Mongo và AQ8 toàn S |
| AN2 DuckDB | Cùng phạm vi kiểm tra cục bộ như AN1 | Full catalog qua Docker, đồng bộ Mongo và AQ8 toàn S |
| AN3 ClickHouse | Kiểm cấu hình tĩnh | Chạy thật, kiểm phiên bản, xóa và replay |
| AN4 Trino | Kiểm cấu hình tĩnh | Chạy thực qua connector Mongo, EXPLAIN và độ ổn định JVM. Hive/HDFS chờ metastore |

Đã xác minh 10 cấu hình Compose bằng config ở hai phạm vi, tối đa 8 CPU và 5 GiB cho cả stack. Chưa đo RAM thực tế khi tải. Đã kiểm tra launcher chặn chạy khi Phase 5 chưa hoàn tất và khi thiếu xác nhận ma trận. Đã kiểm tra trên fixture việc giữ phiên bản khi cập nhật, so sánh kết quả, đọc lại theo checksum, khôi phục sau gián đoạn và tổng hợp các lượt lỗi.

## Đề nghị duyệt

1. Giữ 5 ứng viên, 50 ô chính thức, 50 lượt làm nóng và 150 lượt đo. Tổng vòng 0–2 dự kiến 76.965 yêu cầu logic, khoảng 9 giờ 01 phút theo giả định trong phương pháp. Cần hiệu chỉnh sau pilot. XL nằm ngoài con số này.
2. Trọng số đề xuất lần lượt **35% hiệu năng, 20% đồng thời, 20% độ mới, 15% tài nguyên, 10% vận hành**. Kết quả sai chặn chấm điểm. [Hai phương án kiểm độ nhạy](../phase6/config/scoring.yaml).
3. Sau khi Phase 5 hoàn tất, chạy prepare, correctness rồi pilot. Trước official phải xác nhận lại hash của [ma trận](../phase6/reports/matrix.csv), ngân sách và trọng số được duyệt. Chỉ cho phép chạy khi đủ cổng. Chưa công bố bảng điểm, biểu đồ hiệu năng hay khuyến nghị chọn engine.

**Giới hạn cần xem xét trước khi duyệt.** Nguồn Mongo trong phiên thử lưu dữ liệu xuất theo khối. Đồng bộ giảm byte bằng cách tái sử dụng khối không đổi nhưng mỗi adapter còn dựng lại toàn thế hệ. Chưa đánh giá CDC mức dòng hoặc HTTP production. Nếu cần thử delta thật, phải định nghĩa thêm cách đo và duyệt lại ma trận.
