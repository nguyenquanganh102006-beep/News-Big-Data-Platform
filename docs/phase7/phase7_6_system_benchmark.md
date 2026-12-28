# Phase 7.6 · Pilot toàn hệ thống

Đo ngày 28/12/2026 trên Docker Desktop, dùng 30 bài Bronze thực đã có trên máy. SHA-256 của fixture là `d903fb5578bcc19f15e935825677beef134d1096f239847300ff236b6637fe1f`. Dữ liệu gốc và log từng bài nằm trong `data_artifacts`.

| Lượt | Kết quả đã xác minh |
|---|---|
| B-01 | Dừng trước khi gửi fixture do hàng đợi còn delivery chưa ACK |
| B-02 | MongoDB commit 30/30, DuckDB hiển thị 30/30, đạt 1,324 bài/s. Từ gửi đến xác nhận hàng đợi rỗng mất 30,693 giây. Truy vấn tổng quan xác minh mất 52,129 ms |
| C-01 | MongoDB commit 30/30 và DuckDB hiển thị 30/30 sau khi khởi động lại relay. Batch chạy 64,124 giây. Có 0 commit streaming trong lúc batch chạy do lỗi kết nối, nên lượt này chưa xác minh tải chồng nhau |

Số bài và sự kiện trong MongoDB và DuckDB khớp ở revision 35 cho B-02 và revision 66 cho C-01. C-01 không có sự kiện mới bị tác động để kiểm tra membership. Fixture sự kiện, redelivery và DLQ có bằng chứng riêng. [Xác minh streaming](phase7_2_stream_validation.md)

Đang chạy lại Profile C với cơ chế retry của relay. Các phép đo tải duy trì, P95/P99 đủ mẫu và khôi phục từ checkpoint vẫn cần kiểm chứng.
