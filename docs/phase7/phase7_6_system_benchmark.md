# Phase 7.6 · Pilot toàn hệ thống

Đo ngày 28/12/2026 trên Docker Desktop, dùng 30 bài Bronze thực đã có trên máy. SHA-256 của fixture là `d903fb5578bcc19f15e935825677beef134d1096f239847300ff236b6637fe1f`. Dữ liệu gốc và log từng bài nằm trong `data_artifacts`.

| Lượt | Kết quả đã xác minh |
|---|---|
| B-01 | Dừng trước khi gửi fixture do hàng đợi còn delivery chưa ACK |
| B-02 | MongoDB commit 30/30, DuckDB hiển thị 30/30, đạt 1,324 bài/s. Từ gửi đến xác nhận hàng đợi rỗng mất 30,693 giây. Truy vấn tổng quan xác minh mất 52,129 ms |
| C-01 | MongoDB commit 30/30 và DuckDB hiển thị 30/30 sau khi khởi động lại relay. Batch chạy 64,124 giây. Có 0 commit streaming trong lúc batch chạy do lỗi kết nối, nên lượt này chưa xác minh tải chồng nhau |
| C-02 | 30 commit streaming, Batch hết 4 lần thử do xung đột revision |
| C-03 | Sau khi tăng lên tối đa 12 lần thử có thời gian chờ, cả 30 commit nằm trong 8,574 giây chạy lệnh Batch. DuckDB thấy 30/30. MongoDB và DuckDB cùng revision 127 |

Số bài và sự kiện trong MongoDB và DuckDB khớp ở revision 35 cho B-02 và revision 66 cho C-01. C-01 không có sự kiện mới bị tác động để kiểm tra membership. Fixture sự kiện, redelivery và DLQ có bằng chứng riêng. [Xác minh streaming](phase7_2_stream_validation.md)

C-03 đạt 2,351 bài/s, hàng đợi được xác nhận trống sau 24,920 giây. Từ lúc bắt đầu gửi đến khi quan sát được dữ liệu trên API, P50 là 13,300 giây và P95 là 16,391 giây. Đây là thời gian tính từ đầu đợt. 30 khóa đã có trong catalog do phát lại cùng fixture. Không có sự kiện bị tác động nên phép đo này chỉ xác nhận tải đồng thời và đối chiếu số lượng. Bộ đo cũ lấy danh sách container trước khi Batch khởi động, do đó số liệu tài nguyên chưa bao gồm worker Batch. Từ sau C-03 bộ đo cập nhật danh sách mỗi lần lấy mẫu và từ chối lượt C không có commit chồng nhau.

## Khôi phục có kiểm soát

Chạy `powershell -ExecutionPolicy Bypass -File infra/phase7/check-restore.ps1 -Execute` trên stack thử nghiệm khi hàng đợi rỗng. Flink nhận lại checkpoint 553 sau khi hủy job, báo RUNNING sau 19,591 giây và xác nhận checkpoint 554 sau 22,674 giây. State của job là 0 byte. Chưa thể dùng kết quả này để kết luận về mất dữ liệu khi có backlog hoặc lỗi máy chủ.

Sau đó chạy `docker compose -f infra/phase7/compose.yaml exec -T stream python -m phase7.check_end_to_end --isolated --timeout 100`. Bài mới có manifest Silver sau 3,812 giây ở revision 128, Batch lên 129, replay vẫn giữ 129 và một khóa catalog.

[Chỉ số C-03](pilot_c03.json) · [Thông tin khôi phục](restore.json)
