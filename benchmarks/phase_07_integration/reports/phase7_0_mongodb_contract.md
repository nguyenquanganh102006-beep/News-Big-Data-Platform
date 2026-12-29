# Hợp đồng MongoDB Serving

## Quyền dữ liệu và khả năng tái sử dụng

MongoDB giữ trạng thái Gold có thẩm quyền cho bài chuẩn, vụ chuẩn, liên kết và revision. Serving API đọc chi tiết từ MongoDB. DuckDB nhận projection có thể dựng lại. Dữ liệu Gold xuất ra HDFS là snapshot theo revision. Luồng xử lý gửi đề xuất ghi qua cùng giao diện commit.

[Adapter Phase 4](../../phase_04_database/phase4/mongo.py) đã thử replica set, snapshot transaction, majority journaling, bulk replace/delete, index và truy vấn theo thời gian. Mô hình [Phase 4](../../phase_04_database/phase4/model.py) có ba collection và nhúng quyết định bài vào document. Giới hạn tên `p4_`, `reset` và fault injection thuộc benchmark. `Mongo.write` ghi theo ID nhưng thiếu CAS, nhật ký tiêu thụ revision và hợp đồng publisher production. [Source Phase 6](../../phase_06_analytics/phase6/synchronization/source.py) ghi từng collection rồi cập nhật marker cuối. Mô hình đó không có atomicity đa collection khi crash.

## Collection và truy vấn

| Collection | Document tối thiểu và ràng buộc | Chỉ mục và đường đọc |
|---|---|---|
| events | `_id=event_id`, anchor article, thời gian đăng đầu/cuối, ngày xảy ra, địa điểm và căn cứ, thương vong, trạng thái, revision, schema version | PK; unique partial trên anchor còn hiệu lực nếu kiểm kê dữ liệu cho phép; thời gian đăng đầu và ID; quốc gia/địa phương kết hợp thời gian cho catalog; ngày xảy ra là trục riêng |
| articles | `_id=article_key`, URL/nguồn/thời gian, payload trích xuất, fingerprint, cờ chuẩn, duplicate group, provenance Bronze/Silver, revision | PK; nguồn và thời gian phục vụ tra cứu; group và cờ chuẩn cho đối soát |
| links | `_id=article_key`, `event_id`, quyết định và provenance, revision | Một liên kết hiện hành mỗi bài; index event, thời gian đăng và bài để đọc thành viên |
| reviews | `_id=article_key`, lý do, quyết định, trạng thái, revision | PK; trạng thái và thời điểm cho hàng đợi review |
| revisions | `_id=revision` tăng đơn điệu, operation ID duy nhất, source, commit time, schema version, manifest ChangeSet và tombstone | PK tuần tự cho DuckDB và snapshot; unique operation ID để tra cứu khi retry |
| head | Khóa cố định với revision mới nhất | Đọc mốc snapshot; cập nhật CAS trong transaction |

Trường hiện có lấy từ schema Gold và [projection Phase 6](../../phase_06_analytics/phase6/engines/queries.py). Tên envelope, collection mới và các index mới là thiết kế cần thử migration. Nếu revision lớn, chia log thành các chunk theo revision và ordinal với giới hạn kích thước kiểm thử. Giữ revision manifest và chunks cùng ranh giới commit. Bản ghi tombstone giữ khóa, nguyên nhân, revision, nguồn và khóa đích khi merge. Xóa vật lý chỉ sau khi kiểm tra checkpoint của consumer và thời hạn replay đã duyệt.

## Commit và xung đột

1. Đọc snapshot cùng revision. Stream chỉ đề xuất article mới hay phiên bản đầu vào hợp lệ, liên kết nhẹ, sự kiện tạm và trường tổng hợp suy ra từ thành viên. Stream giữ hiệu chỉnh của batch và trạng thái merge/split. Batch tính lại nhóm L1, liên kết L2, bài chuẩn, thuộc tính sự kiện và provenance trên phạm vi được phép.
2. Bắt đầu transaction trên replica set, kiểm tra operation ID và revision kỳ vọng của từng đối tượng, kể cả đối tượng liên quan và điều kiện tồn tại. CAS trên head tuần tự hóa thứ tự xuất bản. Với điều kiện tạo, kiểm tra unique key và xử lý write conflict. `revision` và `operation_id` là metadata, không thay ID nghiệp vụ.
3. Ghi upsert có điều kiện, cập nhật link/review và tombstone, append ChangeSet, tăng head. Cam kết snapshot read và majority+journal trong MongoDB. Không commit từng collection độc lập.
4. Nếu batch đọc R, stream ghi R+1, batch phải đọc lại dữ liệu và tính lại phạm vi bị ảnh hưởng hoặc đưa vào lượt đối soát tiếp. Bài mới ngoài tập ảnh hưởng giữ nguyên. Không replace toàn collection. Khi kết quả commit chưa rõ, truy vấn operation ID trước khi redelivery.
5. Merge giữ ID sống theo quy tắc nghiệp vụ, dời toàn bộ link rồi tombstone ID cũ trong cùng revision. Split xuất bản vụ giữ lại, vụ mới và các link tương ứng cùng revision. Promote đổi cờ/anchor theo quy tắc nghiệp vụ và giữ provenance, kiểm tra unique index dưới cùng transaction. Serving xem cùng một snapshot khi đọc chi tiết và thành viên.

**UNVERIFIED** giới hạn transaction, schema migration và kiểm soát RBAC trên replica set một máy. Gate 7.2–7.5 cần thử duplicate delivery, unknown commit, conflict, merge/split nhiều link và quay lui replica set. HDFS export và DuckDB chỉ đọc revision đã commit, có thể trễ sau MongoDB.
