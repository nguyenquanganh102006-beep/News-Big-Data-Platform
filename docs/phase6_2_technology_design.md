# Phase 6.2 · Analytics v3

**IMPLEMENTED · chờ kiểm chứng trên S.** Câu hỏi là liệu truy vấn nhanh hơn và khả năng phục vụ nhiều người đọc có đáng với chi phí duy trì dữ liệu mới, tài nguyên và vận hành. MongoDB trực tiếp đủ điều kiện thắng như bốn ứng viên còn lại. Không đổi HDFS 3 DataNode RF2 ORC Snappy, Python + Polars cho batch, Flink cho stream, MongoDB Gold hoặc Phase 5.

## Luồng logic và năm đường thực thi

~~~mermaid
flowchart LR
  S[Snapshot S và cohort Silver] --> G[Gold MongoDB cách ly]
  G --> A[AN0 Aggregation Pipeline]
  G --> C[ChangeSet theo revision]
  C --> P[AN1 Parquet theo bucket] --> L[Polars LazyFrame]
  C --> D[AN2 DuckDB native MERGE] --> SQL[SQL]
  C --> H[AN3 ReplacingMergeTree] --> F[FINAL lọc tombstone]
  G --> T[AN4 MongoDB Connector] --> R[Trino một node]
  A & L & SQL & F & R --> API[AnalyticsService] --> UI[Hợp đồng dashboard thử nghiệm]
~~~

Trong mode A, AN1–AN3 được nạp từ snapshot trước khi đo. Trong mode B, client nạp dữ liệu từ MongoDB và Silver cách ly. Trên AN0 và AN4, Gold và các cột dẫn xuất cùng nằm trong collection được truy vấn. Một số trường thời gian và danh sách được biểu diễn bằng microsecond UTC và JSON để tái lập kiểu khi đọc qua connector. Đây là schema phục vụ benchmark tương thích ở mức logic, chưa phải kết nối vào database production.

| Hạng mục | V2 | V3 |
|---|---|---|
| Ghi thay đổi | Chuyển khối có thay đổi rồi dựng lại sáu bảng | So sánh khóa, ghi các bản ghi đổi, xác nhận revision, tách B7 |
| AN0 và AN4 | Có namespace bản sao | Dùng trực tiếp bản Gold của phiên, tách chỉ mục và schema connector |
| Đọc đồng thời | Kiểm số vụ | Kiểm từng câu trả lời theo phiên bản, gồm địa lý, thương vong và bộ lọc |
| Workload | Một phần tham số không đến engine | Tham số xác định bằng seed, đối chiếu độc lập, thêm H2 |
| Đo tài nguyên | Thiên về client | Chốt hai biên đo với host, cộng RAM cùng thời điểm, ghi số liệu nền riêng |

## Quyết định vật lý

- AN0 dùng chỉ mục ghép ngày, địa lý, nguồn và quan hệ thành viên. MongoDB thực thi match, lookup, group, sort và phân trang. Kiểm tra executionStats khi pilot.
- AN1 dùng Zstd, row group 65.536 dòng, bucket băm khóa ổn định và hard link cho file giữ nguyên. Predicate khóa chính chính xác chọn một bucket. Truy vấn thời gian còn phụ thuộc thống kê Parquet. Không sinh file mới cho từng dòng.
- AN2 dùng bảng native có thứ tự, MERGE và DELETE trong transaction, đọc theo cursor có snapshot. Tính chi phí checkpoint lần nạp đầu và kích thước thư mục gồm WAL.
- AN3 dùng khóa thay thế theo định danh bất biến. Địa lý và ngày có thể được sửa nên không dùng chúng làm khóa loại phiên bản. Với quy mô này giữ một partition mỗi bảng. Đọc FINAL trước khi lọc tombstone, tính cả chi phí này và ghi nhận merge quan sát được qua system.part_log.
- AN4 dùng schema connector tường minh và kết nối theo luồng. Phải kiểm EXPLAIN trước khi xác nhận phần đẩy xuống MongoDB. Chỉ thử một node, không cộng điểm liên hợp Hive hay HDFS.

[Chi tiết đồng bộ](../phase6/synchronization/README.md) · [Kế hoạch thực thi từng câu](../phase6/config/query_execution_v3.csv) · [Ngân sách và điểm](phase6_resources_scoring.md) · [Dữ liệu](phase6_datasets.md)

## Ranh giới công bằng

Mọi engine nhận cùng dữ liệu, tham số và oracle. Chỉ lưu cột dẫn xuất theo dòng, không lưu đáp án, không bật cache kết quả hay pre-aggregation. Nếu bổ sung profile tổng hợp trước phải tạo phiên riêng và tính cả phí nạp, cập nhật, dung lượng và bảo trì. Mỗi ứng viên có một cấu hình đề xuất cho mỗi mode. Mọi thay đổi sau khi khóa phiên yêu cầu phiên mới. Chưa có vòng tuning thực nghiệm.
