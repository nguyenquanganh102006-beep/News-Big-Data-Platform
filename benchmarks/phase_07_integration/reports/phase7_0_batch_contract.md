# Batch Contract

## Nguồn, phạm vi và thứ tự

Python + Polars dùng `phase7/batch.py::process_window` để gọi `classify_rows`, `history_duplicates` rồi `extract_rows`. Hợp đồng `phase7-batch-v4` tham gia chữ ký checkpoint của scheduler. Lần đối soát kế tiếp đánh giá lại các chữ ký v3 đã cũ. Giữ nguyên thuật toán phân loại, trích xuất, L1 và L2. Xem [kết quả Phase 2](../../phase_02_batch/reports/phase_2/v2/report.md).

- Incremental chạy khi có bài cần xử lý, mỗi 24 giờ. L2 xét 72 giờ theo UTC publication time, phạm vi ghi là partition hoặc window cần đối soát. Late dirty day ngoài 72 giờ được backfill riêng, có thêm ngày context đọc-only cho L1 khi cần. Bài accident sau late input trong 72 giờ có thể được đánh dấu revisit. Kiểm tra `windows.batch_changes`, `BATCH_HOURS` và `BATCH_SECONDS`.
- Nguồn là journal/manifest Bronze đã commit cùng revision Gold đầu vào. Chỉ tái sử dụng Silver Streaming tương ứng article_key, input_fingerprint và processing_version. Chọn body theo observed_at và xử lý lại khi bằng chứng không còn khớp.
- Full rebuild xử lý toàn bộ manifest trong namespace riêng, sắp xếp cho phép kết quả quyết định ổn định và so sánh checksum/tổng số với oracle. Chuyển manifest active bằng CAS sau verify. Dữ liệu phát sinh sau snapshot cần catch-up trước cutover. OPEN DECISION ngưỡng downtime và cơ chế cutover thực tế.
- Chuẩn hóa → lọc tai nạn → L1 → trích xuất → Silver Batch → L2 → tổng hợp và commit MongoDB. L1 chỉ so sánh bài accident, gồm cả ngữ cảnh 24 giờ trước cửa sổ. Các nhãn khác vẫn còn trong Silver và không giữ liên kết trùng cũ. Chỉ tái sử dụng bằng chứng Silver khi fingerprint và phiên bản xử lý hợp lệ. Bài trùng giữ lineage, không tạo sự kiện riêng. L2 Batch 72 giờ độc lập với lịch 24 giờ. Streaming không chạy L1 và giữ L2 4 giờ.

## Publish và hồi phục

Run ID cố định theo input manifest, phạm vi và processing version. Đọc snapshot ở watermark W và giữ expected revision của article/event/association. Ghi Silver Batch qua file staging rồi publish manifest bất biến. MongoDB là điểm hiển thị canonical. Đề xuất transaction cho mỗi nhóm xung đột gồm patch canonical, membership, revision, tombstone, outbox và checkpoint. Batch lớn có thể commit nhiều nhóm độc lập, tiến độ partition chỉ tăng khi mọi nhóm đã hoàn thành. Transaction group vượt giới hạn kích thước cần staging + con trỏ revision hoặc tách nhóm có chứng minh độc lập, OPEN DECISION. Không publish file rời cho reader đọc theo prefix.

CAS thất bại thì đọc lại bài và sự kiện liên quan, chạy lại phần bị ảnh hưởng trên revision mới, không blindly overwrite. Refresh aggregation từ membership hiện hành. Nếu tiến trình chết giữa Silver và MongoDB, chạy lại cùng run ID, kiểm tra manifest/transaction receipt và hoàn thành phần còn thiếu. Giữ manifest orphan để reconcile. Checkpoint chứa W, phạm vi, run ID, revision đích, manifest hash, state các partition và lỗi. Quarantine row lỗi theo ID và nguyên nhân. Partition lỗi giữ dirty; replay chỉ partition chưa hoàn tất hoặc có thay đổi phụ thuộc.

| Trường hợp | Quy tắc |
|---|---|
| Hai nhánh cùng xử lý bài | Một article_key và nhiều revision hợp lệ. Batch promotion chỉ áp dụng với fingerprint đã đọc hoặc tính lại sau CAS conflict |
| Batch merge hai sự kiện | Xác định canonical theo logic nghiệp vụ hiện hành. Cập nhật các liên kết, anchor, mặt tổng hợp, redirect/tombstone và outbox trong cùng nhóm |
| Batch split một sự kiện | Tính lại nhóm bằng matching hiện hành, phát sinh ID theo anchor, di chuyển liên kết, sửa/tombstone sự kiện cũ nếu cần. Auditable mapping old → new |
| Đổi bài canonical | Giữ article keys gốc, cập nhật duplicate group và bài được đại diện. Kiểm tra quan hệ anchor và membership trước commit |
| Sửa thông tin sự kiện | Recompute trường được dẫn xuất, lưu provenance và revision. So revision cả event và membership |
| Bài mới trong lúc Batch chạy | Bài sau W vẫn đi stream; batch xử lý kỳ sau hoặc nạp lại candidate trong phạm vi chịu CAS conflict. Không làm lùi watermark hay xóa bài mới |

Merge, split và promotion production phải được chứng minh bằng fixture tương đương. Không thay confidence, event namespace, ID scheme hay mô hình matching.
