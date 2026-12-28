# Tiêu chí nghiệm thu Phase 7

| Phase | Bằng chứng bắt buộc |
|---|---|
| 7.0 | Audit code, đối chiếu lịch sử, contract tầng dữ liệu, stream/batch, MongoDB/DuckDB, tài nguyên, failure matrix, sơ đồ và danh sách quyết định mở. Review trước khi bắt đầu triển khai |
| 7.1 | Boot và restart trên profile A/B/C, kiểm tra đường đi mạng và readiness thực tế. RF3 trên đúng 3 DataNode, kiểm tra volume và replica set, lưu CPU/RAM/disk quan sát |
| 7.2 | Golden fixture xác nhận matching nhẹ V2, tương đương ở cấp bài và sự kiện, redelivery idempotent, xử lý watermark, DLQ và ACK đúng ranh giới khi crash |
| 7.3 | L1 tại batch, L2 đối soát, full và incremental replay, revision conflict, split/merge/promotion đúng lineage, bài mới không mất khi batch chạy |
| 7.4 | AQ8 và kiểm thử ChangeSet, read API, replay và rebuild, kiểm tra tải truy vấn khi writer đang ghi, đối chiếu đủ 28 chức năng |
| 7.5 | End-to-end parity theo từng layer, lỗi trong failure matrix, RPO/RTO thực, recovery không phá lineage và toàn vẹn dữ liệu |
| 7.6 | Báo cáo throughput, P50/P95/P99 đủ mẫu, usage toàn stack, backlog, freshness, correctness và recovery theo profile, log và môi trường tái lập |

Mỗi bước phải ghi fixture và version, log thực, số lượt thử lại và tiêu chí đạt. Các khả năng chưa kiểm chứng được ghi UNVERIFIED. Các thay đổi hợp đồng nghiệp vụ, ID, confidence và SLO cần chủ dự án duyệt.
