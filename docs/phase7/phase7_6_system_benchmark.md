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

## Đợt 1.000 bài RSS

Ngày 28/12/2026, phát một đợt 1.000 khóa bài riêng biệt từ các tệp thu ngày 01/12. Các bài thuộc 65 ngày xuất bản. Không dùng lượt này để suy ra lưu lượng RSS đều đặn. Tệp [JSON tổng hợp](rss1000.json) lưu checksum, thời gian, thống kê theo dịch vụ và đối chiếu kết quả. Log chứa từng khóa và dữ liệu gốc ở máy đo.

| Phép đo | N | P50 | P95 | P99 |
|---|---:|---:|---:|---:|
| Từ đầu đợt đến Gold, giây | 1.000 | 383,88 | 802,51 | 842,33 |
| Từ Gold đến khi API thấy revision, giây | 1.000 | 1,50 | 2,44 | 5,84 |
| Từ đầu đợt đến API, giây | 1.000 | 385,50 | 804,10 | 844,82 |
| HTTP tổng quan trong lúc cập nhật, ms | 1.537 | 17,77 | 121,25 | 189,79 |

- Đã ghi 1.000/1.000 bài và quan sát đủ revision trên API. Tốc độ đến lần ghi cuối đạt 1,174 bài/giây. Hàng đợi về 0 sau 857,397 giây. Hàng đợi lớn nhất quan sát được là 983 tin. Các mốc tính từ đầu đợt gồm thời gian chờ xử lý. Thời gian tới API còn gồm chu kỳ thăm dò.
- 92 lần lấy mẫu Docker cho thấy tổng working set lớn nhất 3,30 GiB, CPU lớn nhất 3,11 lõi. Worker Streaming dùng tối đa 746 MiB trên trần 768 MiB. Phép đo dùng 11 container phục vụ luồng thử. Không chạy giao diện Streamlit hoặc crawler trong đợt. Các đỉnh lấy mẫu có thể thấp hơn đỉnh tức thời.
- Tại revision 1129 cả kho có 22 bài Gold, 15 sự kiện. 13 sự kiện có liên quan đến bộ thử. [Sau Batch](batch.json), hai kho vẫn có 22 bài Gold, còn 12 sự kiện, 10 liên quan đến bộ thử. Đã so từng tập khóa thành viên của 13 và 10 sự kiện, tất cả đều khớp. Số liệu cả kho bao gồm dữ liệu thử trước đó.
- Lượt B này chạy trước thay đổi giới hạn đọc catalog theo khóa, watermark Flink và bản sửa mở lại DuckDB. Chưa dùng kết quả này làm số đo tốc độ của các thay đổi mới. B-02 và C-03 có 30 bài phát lại nên không so tốc độ với bộ 1.000 bài.
- Khoảng cách giữa thời gian từ đầu đợt và độ trễ từ Gold tới API cho thấy hàng đợi trước Gold chiếm phần lớn thời gian chờ trong đợt này. Cần đo thêm với tốc độ tin đến ổn định trước khi chọn SLO.

### Tái lập đợt tải

Dùng môi trường thử độc lập đã qua [smoke](../../infra/phase7/README.md), profile stream và analytics, hàng đợi trống. Dùng cùng phiên bản dữ liệu Bronze, kiểm tra SHA-256 trước khi phát. Dùng kho sạch nếu muốn đo đường xử lý bài mới. Các revision và tổng số toàn kho phụ thuộc trạng thái đầu.

```powershell
$env:PYTHONPATH='src;tests'
.venv/Scripts/python.exe -m phase7.prepare_rss_fixture --output data_artifacts/rss-new.json
.venv/Scripts/python.exe -m phase7.system_benchmark measure --fixture data_artifacts/rss-new.json --output data_artifacts/b-new.json --profile B --timeout 3600
```

Chạy lại bộ tạo trên máy đo cho cùng SHA-256 `f2c6e3c663039262089519664d07c445608321f142b9ba20be70a41526d6da07`. Phần [kiểm tra sự cố](phase7_5_recovery.md) có hướng dẫn và kết quả riêng.
