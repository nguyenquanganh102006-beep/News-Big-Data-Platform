# Phase 6 v3 · Ngân sách, đo tài nguyên và chấm điểm

**WAITING_FOR_EXECUTION.** Cấu hình dưới đây là đề xuất cần duyệt. Hiện chưa có kết quả đo hay thứ hạng. Phép kiểm tra Compose chỉ xác minh cấu hình khai báo.

## Phân bổ tài nguyên

Mỗi ô ghi số CPU logic và MiB RAM. Tổng mỗi lượt là 8 CPU và 5.120 MiB. Client bao gồm API, thư viện nhúng và mã đồng bộ nếu có. Tài nguyên của MongoDB vẫn nằm trong ngân sách khi truy vấn trực tiếp.

| Ứng viên | Mode A, chỉ truy vấn | Mode B, toàn luồng |
|---|---|---|
| AN0 | Mongo 4/3072 + client 4/2048 | Mongo 4/3072 + client 4/2048 |
| AN1 | Client Polars 8/5120 | Mongo 2/1024 + client Polars 6/4096 |
| AN2 | Client DuckDB 8/5120 | Mongo 2/1024 + client DuckDB 6/4096 |
| AN3 | ClickHouse 4/3072 + client 4/2048 | Mongo 2/1024 + ClickHouse 2/2048 + client 4/2048 |
| AN4 | Mongo 2/1024 + Trino 2/2048 + client 4/2048 | Mongo 2/1024 + Trino 2/2048 + client 4/2048 |

```mermaid
flowchart LR
  A[Mode A] --> D[AN0 và AN4 giữ Mongo]
  A --> I[AN1–AN3 bỏ Mongo sau chuẩn bị]
  B[Mode B] --> S[Gold Mongo + đồng bộ nếu cần + engine + client]
  D --> H[Host đọc mọi container của lượt]
  I --> H
  S --> H
  H --> P[Chuẩn bị]
  P --> M[Đo workload]
  M --> R[Quan sát nền 1 giây]
```

Cấu hình cơ sở ở [Compose](../phase6/docker/compose.yaml). Lần lượt áp dụng tệp theo mã ứng viên và tệp `-isolated` nếu có. [Ma trận ngân sách](../phase6/config/engines.yaml) lưu phân bổ. Không cấp GPU. RAM cộng swap bằng RAM. Trino chạy một node, heap tối đa 1.152 MiB và hai CPU. DuckDB dùng giới hạn 2.560 MiB trong A và 1.792 MiB trong B để chừa bộ nhớ cho client. Polars nhận tối đa 8 hoặc 6 thread khi chạy nhúng. Mỗi engine có một cấu hình ban đầu cho từng mode. Chưa thử tuning thực tế. Nếu pilot phát hiện cần tinh chỉnh, cho mỗi ứng viên cùng một lần sửa, công bố cả hai cấu hình và dùng phiên mới trước khi khóa official.

## Ranh giới phép đo

1. Host kiểm tra cgroup v2, tổng quota, trạng thái Phase 5, host và Docker trước khi chạy. Không gắn Docker socket vào client. Host giữ thời gian khởi động dịch vụ riêng. Client lưu thời gian tải dữ liệu, khởi tạo và nạp ban đầu.
2. Client ghi tín hiệu `start` sau chuẩn bị và làm nóng. Host chụp bộ đếm tất cả container rồi trả xác nhận. Sau vùng đo, client ghi `stop` và chờ xác nhận lần hai. Cơ chế này giữ cả client có lượt chạy rất ngắn tồn tại đến khi host đã lấy số đo. B7 direct bao gồm cấp phát Gold. Các phép kiểm tra kết quả sau khi đo nằm ngoài cửa sổ tính CPU cho truy vấn.
3. Host lấy song song Docker stats từ mỗi dịch vụ, khoảng 250 ms một lần cộng thời gian lấy mẫu. CPU là tổng chênh lệch bộ đếm tích lũy. Số lõi sử dụng bình quân lấy CPU giây chia thời lượng giữa hai mẫu biên. RAM là tổng usage cùng lần lấy mẫu, có thể gồm cache. Đỉnh là giá trị lớn nhất của tổng này. RAM trung bình là trung bình các tổng quan sát. Sai lệch giữa thời điểm chụp và bộ định thời truy vấn đặc biệt đáng chú ý với B1. Xem `collection_s`, `span_s` và log host. Đỉnh ngắn giữa hai mẫu có thể bị bỏ qua.
4. Lưu I/O đọc và ghi, RX và TX riêng theo container và toàn bộ stack, cùng CPU throttling. RX và TX có thể gồm lưu lượng nội bộ giữa các dịch vụ. Không cộng hai chiều để suy ra dung lượng truyền duy nhất. Bộ đếm không có được ghi null. Client ghi tổng dung lượng thư mục làm việc cuối lượt, có thể bao gồm tệp engine. Không cộng nó lần nữa vào dung lượng lưu trữ.
5. Host giữ client chờ thêm một giây để quan sát chi phí nền riêng rồi đọc `memory.events`, `memory.swap.current` và `memory.swap.peak` nếu kernel hỗ trợ. Khoảng này chỉ phản ánh công việc còn chạy ngay sau workload. Nó không bao quát toàn bộ compaction hay bảo trì. Lượt thiếu container, thiếu CPU hoặc RAM, có OOM, dùng swap hoặc thiếu xác nhận sẽ dừng. Các log host được giữ cho từng lần thử. Khi tiến trình chết trước biên cuối, không dùng phần đo dở để xếp hạng.

## Quy tắc chấm điểm đề xuất

[Đặc tả máy đọc được](../phase6/config/scoring.yaml) gắn với mã duyệt cùng ma trận và ngân sách. Chỉ dùng kết quả official đã qua B0, AQ8 và pilot, đủ ba lần đạt cho từng ô. Kiểm tra checkpoint, phần cứng, chữ ký adapter, dataset, chuỗi tham số và độ phủ mẫu. Bất kỳ thiếu hụt bắt buộc nào đều chặn công bố. B7 báo cáo riêng, AN0 và AN4 ghi `NOT_APPLICABLE` cho rebuild. Không cộng B7 vào điểm.

| Trục | Chỉ số | Cách gom |
|---|---|---|
| Hiệu năng | P50, P95, QPS thành công | B1, B2, B4. Tách loại truy vấn trong từng ô. S dùng lại B2 đúng một lần |
| Đồng thời | P95, QPS, tỷ lệ lỗi ngoài timeout và tỷ lệ timeout | B3 và B6. Có tính lỗi và dấu timeout của những lần thử lại cùng khóa và cùng loại truy vấn |
| Độ mới | P95 từ commit tới xác nhận thấy thay đổi, tỷ lệ phản hồi cũ, byte BSON đồng bộ mỗi thay đổi | B5 và B6 có trọng số ngang nhau. Tỷ lệ cũ chỉ tính từ lượt đọc B6. Byte chỉ tính bản ghi xuất thêm từ Gold |
| Tài nguyên | CPU giây mỗi yêu cầu, đỉnh RAM, tổng dung lượng, CPU giây mỗi thay đổi | CPU và RAM của B1–B4. Dung lượng B3 gồm Gold và bản lưu phụ, tính Gold một lần. CPU B5 tính toàn tuyến cập nhật và truy vấn xác nhận |
| Vận hành | Dịch vụ, số bản sao phụ, độ phức tạp đồng bộ và bảo trì | Thuộc tính chốt trước chạy, theo bảng bên dưới |

QPS mỗi loại tính số yêu cầu thành công của loại đó trên thời gian toàn ô. Không dùng nó làm QPS của một workload đơn loại. Tính P50/P95 theo nearest rank bên trong từng loại và lượt. P99 cần ít nhất 1.000 mẫu thành công trong cùng nhóm. Không gộp các lớp truy vấn để tính điểm. Tính trung bình qua các lần lặp cùng điều kiện. Với chỉ số càng cao càng tốt, điểm chuẩn hóa là `(x-min)/(max-min)`. Với chỉ số càng thấp càng tốt, dùng `(max-x)/(max-min)`. Khi mọi ứng viên bằng nhau, tất cả cùng được một điểm. Chỉ số, lớp trong ô và ô trong trục lần lượt được lấy trung bình đều. Nhân các trục với trọng số phần trăm rồi cộng để được thang 100. Đồng điểm giữ cùng thứ hạng.

| Ứng viên | Dịch vụ gồm client | Bản sao phụ | Đồng bộ | Bảo trì |
|---|---:|---:|---:|---:|
| AN0 | 2 | 0 | 0 | 0 |
| AN1 | 2 | 1 | 2 | 2 |
| AN2 | 2 | 1 | 1 | 1 |
| AN3 | 3 | 1 | 2 | 3 |
| AN4 | 3 | 0 | 0 | 1 |

Đồng bộ nhận 0 khi đọc trực tiếp, 1 khi dùng giao dịch cục bộ và 2 khi tự quản lý nhiều tệp hoặc phiên bản. Bảo trì chấm phần tăng thêm so với Gold, từ 0 khi không thêm kho hay connector, 1 cho checkpoint cục bộ hoặc connector, 2 cho manifest cùng compaction, 3 cho dịch vụ lưu trữ độc lập kèm merge và quản lý phiên bản. Đây là rubric kiến trúc cần phê duyệt, không phải số liệu vận hành quan sát được.

| Hồ sơ | Hiệu năng | Đồng thời | Độ mới | Tài nguyên | Vận hành |
|---|---:|---:|---:|---:|---:|
| Cân bằng (`proposed`) | 35 | 20 | 20 | 15 | 10 |
| Ưu tiên hiệu năng | 50 | 20 | 10 | 10 | 10 |
| Ưu tiên độ mới | 25 | 20 | 30 | 15 | 10 |
| Hạn chế tài nguyên | 25 | 15 | 20 | 30 | 10 |

## Tái lập báo cáo

```powershell
python -m phase6.benchmark.summary --session <session>
python -m phase6.benchmark.ranking --session <session>
```

Thay `<session>` bằng tên phiên. Báo cáo và `ranking_v3.json` nằm trong `data_artifacts/phase6/bench/<session>/summary/`. Có thể tạo báo cáo tiến độ khi mới có một phần dữ liệu. Xếp hạng chỉ hoạt động khi đủ bằng chứng và phê duyệt. Bảng xếp hạng khác nội dung đã lưu cần phiên mới. Không tự chọn engine từ các điểm này.
