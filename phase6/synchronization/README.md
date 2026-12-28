# Đồng bộ Analytics v3

Môi trường kiểm thử có một tiến trình điều phối ghi và nhiều luồng đọc. Mỗi lượt bắt đầu từ cùng phiên bản dữ liệu. Tất cả tên database mới đều do adapter tạo ngẫu nhiên trong mạng Compose. B0 và B5 chạy trên MongoDB thật khi mở khóa thực nghiệm. Unit test cục bộ chỉ xác minh hợp đồng và các adapter không cần dịch vụ.

```mermaid
flowchart TD
    A[Ảnh Gold kế tiếp của trace v2] --> D[So sánh theo khóa và NULL]
    D --> C[ChangeSet theo revision]
    C --> M[Ghi các document bị ảnh hưởng và marker lên MongoDB]
    M --> T[AN0 và AN4 đọc cùng Gold]
    M --> R[AN1, AN2, AN3 đọc lại các khóa bị ảnh hưởng]
    R --> P[Cập nhật trường dẫn xuất của các bản ghi liên quan]
    P --> S[Công bố revision mới]
    T --> V[Đọc kiểm chứng kết quả và watermark]
    S --> V
```

## Hợp đồng

- `ChangeSet.between` kiểm tra schema, khóa, liên kết và tạo tập insert, upsert, delete cho bốn bảng Gold. Khóa chính là `event_id` cho sự kiện và `article_key` cho ba bảng còn lại. Thay đổi theo thứ tự dòng không tạo bản ghi mới.
- Mỗi lần merge, split, sửa số thương vong, liên kết lại hoặc cập nhật đến muộn dùng cùng cơ chế. `project` tính lại các cột dẫn xuất trên tập khóa chịu ảnh hưởng, kể cả `p_member` tại catalog. Silver gốc bất biến trong trace Gold này.
- Phiên bản cũ bị bỏ qua. Cùng phiên bản với commit khác và bước nhảy revision gây lỗi. Replay AQ8 là một lượt xác nhận có marker mới và không thay đổi các dòng nghiệp vụ. Trình đọc chỉ thấy một revision trong mỗi lần `pin`.
- `diff_ms` đo riêng thời gian lập delta từ trace. `commit_ms` tính cả công việc phía Gold và chờ trình đọc khi cần thiết. Sau commit, runner đo đến khi đọc đúng kết quả tổng hợp và chi tiết. `transfer_bytes` là kích thước BSON của các document đọc qua nhánh sao chép. Lưu lượng giao thức thực tế đo riêng qua bộ đếm mạng toàn stack.
- Khi có lỗi ghi, phiên dừng và từ chối đọc trạng thái có thể thiếu dữ liệu. Việc phục hồi dùng lượt mới từ dataset đã khóa. Chưa có CDC bền vững hoặc khả năng tiếp tục giữa một lần ghi thất bại.

## Cách thực thi

| Adapter | Lưu trữ và công bố | Chi phí cần xem |
|---|---|---|
| AN0 | Document Gold theo khóa, upsert và delete theo lô, marker cuối cùng. Chỉ mục ghép cho thời gian, địa lý, nguồn và membership. | Ghi cột dẫn xuất, cập nhật chỉ mục, đợi reader và kế hoạch executionStats |
| AN1 | Parquet Zstd với row group tối đa 65.536 dòng. Chia bucket bằng hash khóa ổn định trong phiên, khoảng 32.768 dòng mỗi bucket ở bảng lớn. Tạo lại các bucket có thay đổi và liên kết cứng tệp còn lại rồi đổi con trỏ dưới khóa. | Số bucket ghi, byte Parquet, chi phí giữ phiên bản cũ đến khi độc giả cuối cùng trả khóa |
| AN2 | Bảng DuckDB với khóa chính, MERGE và DELETE trong transaction. Mỗi reader dùng một transaction riêng. Checkpoint sau nạp ban đầu. | Ghi WAL, checkpoint, tệp tạm, CPU và bộ nhớ |
| AN3 | ReplacingMergeTree theo định danh bất biến, một partition mỗi bảng. Phiên bản mới và tombstone ghi nối tiếp. Mỗi truy vấn dùng FINAL rồi lọc tombstone. | Đọc FINAL, dung lượng part, merge đã xuất hiện trong system.part_log tại thời điểm đo |
| AN4 | Trino đơn node dùng trực tiếp MongoDB của AN0 trong lượt độc lập, khai báo schema và dùng lại kết nối theo luồng. | Chi phí connector, kế hoạch EXPLAIN và truy vấn phần còn lại ở Trino |

AN0 và AN4 ghi Gold trực tiếp trong bước commit, gồm cập nhật trường phục vụ truy vấn. Thời gian nạp Gold, Silver và xây chỉ mục có trường riêng trong `initial_commit`. B7 không có bước xây lại kho bản sao cho hai ứng viên này. AN1 gộp lại mỗi bucket khi cập nhật nên số tệp trong một phiên bản được giới hạn, không tích lũy tệp riêng theo từng thay đổi.

## Giới hạn cần kiểm chứng

- Điều phối bằng khóa trong client áp dụng cho các truy vấn đi qua runner. Mongo standalone và ClickHouse đợi các reader đang đọc kết thúc trước khi ghi nhiều bảng. Khóa này không bảo vệ ứng dụng bên ngoài. Chỉ công bố sau khi thao tác vật lý thành công.
- Phiên bản trace và danh sách khóa nằm trong bộ nhớ. Chi phí kiểm tra diff phụ thuộc kích thước Gold. AN1 cần filesystem hỗ trợ hard link trong vùng tạm của client. AN3 cần quyền đọc part log, các merge chưa ghi log không thuộc số liệu này.
- Cần xác minh thêm trên S với cả năm engine, nhất là schema connector, pushdown, kế hoạch truy vấn và chi phí chờ của B6. Không dùng kết quả fixture nhỏ để suy ra hiệu năng hoặc phê duyệt official.
