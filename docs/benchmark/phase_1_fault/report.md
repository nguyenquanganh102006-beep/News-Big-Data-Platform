# HDFS khi một DataNode dừng — đo lại Phase 1

**RF2 và RF3 đều đọc đủ 17.151 dòng, khớp SHA-256 ở cả hai lượt khi client thử lại và loại trừ node lỗi.** Sau khi NameNode xác nhận đã loại DataNode, cả hai cũng đọc đủ ngay lần đầu. Chỉ tăng RF không bảo đảm yêu cầu WebHDFS đầu tiên sẽ thành công.

[Hướng dẫn tái lập](README.md) · [Sáu lượt gốc](raw/) · [CSV thống kê](summary.csv) · [Mốc thời gian](timeline.csv) · [HTTP và chuyển hướng](attempts.csv) · [Vị trí block](placements.csv) · [Log NameNode](namenode.json)

## 1. Kết quả truy cập

Ngày 27/12/2026, chạy tuần tự RF1, RF2, RF3, RF2, RF3, RF1. Chỉ tắt một DataNode giữ tệp lịch sử mỗi lượt. Ba DataNode và một NameNode trên Docker cùng máy với client. Giữ giới hạn 1 CPU và 640 MiB mỗi node, Parquet Snappy, 12 tệp gộp theo đợt từ 13.940 dòng lịch sử và 3.211 dòng mới. Mỗi tệp có một block. Đã xác nhận ba node sống, vị trí bản sao phân biệt và hash đủ dữ liệu trước cả sáu lần tắt. Không chạy lại các kịch bản lưu trữ khác. Crawler ngoài cụm vẫn hoạt động, có thể gây nhiễu CPU và I/O.

| RF và lượt | Ngay khi tắt, không retry | Block đọc được | Ngay khi tắt, có retry | Số lần thử thêm | Sau xác nhận, không retry |
|---|---:|---:|---:|---:|---:|
| [RF1 · 1](raw/rf1-1.json) | 2.311 (13,47%) | 8/12 | 2.311 | 8 | 2.311 |
| [RF1 · 2](raw/rf1-2.json) | 2.011 (11,73%) | 7/12 | 2.011 | 10 | 2.011 |
| [RF2 · 1](raw/rf2-1.json) | 16.251 (94,75%) | 9/12 | 17.151 | 1 | 17.151 |
| [RF2 · 2](raw/rf2-2.json) | 15.740 (91,77%) | 7/12 | 17.151 | 3 | 17.151 |
| [RF3 · 1](raw/rf3-1.json) | 2.011 (11,73%) | 7/12 | 17.151 | 3 | 17.151 |
| [RF3 · 2](raw/rf3-2.json) | 1.500 (8,75%) | 5/12 | 17.151 | 5 | 17.151 |

![Tỷ lệ dòng và tỷ lệ yêu cầu thành công](access.png)

Hai nhánh đọc bắt đầu cách nhau tối đa 1,2 ms nhưng gọi OPEN độc lập, nên có thể được chuyển đến các DataNode khác nhau. **So cùng yêu cầu trong nhánh retry** cho thấy RF1 giữ nguyên 15/24 yêu cầu thành công qua hai lượt, RF2 tăng từ 20/24 lên 24/24 và RF3 tăng từ 16/24 lên 24/24. Mọi lần ConnectTimeout trong hai nhánh đọc ngay đều trỏ tới node đã tắt. Có 29 timeout ở nhánh không retry và 21 ở nhánh retry. RF1 nhận 18 phản hồi HTTP 403 khi thử thêm sau khi loại địa chỉ lỗi. Các lỗi đều được giữ trong log kể cả khi lần sau thành công.

Ví dụ ở RF2 lượt 1, tệp inc02400 được chuyển tới 172.18.0.3:9866. Kết nối đến cổng HTTP ánh xạ bị timeout. Client gửi lại OPEN kèm excludeDatanodes với địa chỉ trên, nhận chuyển hướng tới 172.18.0.4:9866 và đọc thành công HTTP 200. Đây là địa chỉ truyền block dùng để nhận dạng DataNode. URL và cổng HTTP thực nằm trong [log từng lần gọi](attempts.csv).

## 2. Vì sao kết quả trước khác?

Trong [phép đo cũ](../phase_1_storage.md), RF2 chỉ trả 2.911 dòng cả hai lượt. [Timeline cũ](../phase_1/failure_timeline.csv) cho thấy yêu cầu đầu tiên gửi trước dòng removeDeadDatanode khoảng 2 giây, trong khi RF3 gửi cùng giây hoặc sau đó. Client cũ không loại địa chỉ lỗi để thử lại. Log cũ không lưu đủ đích từng lần chuyển hướng nên chưa thể khẳng định chính xác mọi yêu cầu từng thất bại vì nguyên nhân nào.

Lần này dùng cả log khớp IP node vừa tắt và tập hai node sống trước phép đọc xác nhận. Cả RF2 lẫn RF3 đều có ít nhất một bản sao sống của từng block ngay từ lúc tắt. Tệp lịch sử chứa 81,28% tổng số dòng. Nhánh không retry của RF3 trúng node chết khi đọc tệp này cả hai lượt, còn RF2 đọc được nó cả hai lượt. Bởi vậy, chỉ nhìn số dòng lần đầu có thể dẫn đến kết luận ngược về độ an toàn của RF3.

## 3. Gián đoạn và phục hồi

![Khoảng quan sát gián đoạn](interruption.png)

- RF1 có 4 và 5 block không còn vị trí sống, đúng số block không đọc được. Cả 22 lần dò đều không đọc đủ. Khoảng từ lúc dừng đến khi quan sát thấy truy cập đủ trở lại nằm trong 16,63–29,76 giây và 16,58–28,58 giây. Cận trên gồm thời gian quét xác nhận. Đây là mất truy cập tạm thời, cả hai lượt đều khớp hash sau khi khởi động lại.
- RF2 có 32/32 vòng dò thành công với retry. RF3 có 29/29. Không quan sát thấy vòng dò thất bại hoàn toàn ở hai RF này. Không thể khẳng định gián đoạn đúng 0 giây vì có timeout ở từng yêu cầu và có khoảng cách giữa các lần dò. Hai nhánh retry đọc đủ trước khi NameNode xác nhận lỗi. Cận trên ở biểu đồ là thời gian tới lần đầu quan sát thành công khi không có vòng lỗi.

| RF | Trung vị đọc trước khi tắt (s) | Ngay, không retry (s) | Ngay, có retry (s) | Sau xác nhận (s) | Sau bật lại (s) |
|---|---:|---:|---:|---:|---:|
| RF1 | 0,920 | 1,596 | 2,053 | 0,189 | 3,266 |
| RF2 | 0,932 | 1,638 | 2,917 | 0,653 | 2,556 |
| RF3 | 0,563 | 1,714 | 2,237 | 0,557 | 2,103 |

Độ trễ đo đến khi nhận và đối chiếu byte, kể cả các yêu cầu thất bại. Ví dụ RF1 sau xác nhận trả lỗi nhanh trên block thiếu nên thời gian ngắn không thể coi là đọc nhanh hơn. Bảng CSV lưu trung vị, min, max và độ lệch chuẩn mẫu. Với hai lần đo, trung vị là trung bình cộng của hai giá trị và chưa đủ để ước lượng độ tin cậy dài hạn.

![Thời gian phát hiện và kiểm tra sau bật](recovery.png)

| RF | Phát hiện lỗi (s) | Đăng ký lại (s) | Đọc đủ sau bật (s) | Xác nhận lại đúng RF sau bật (s) |
|---|---:|---:|---:|---:|
| RF1 | 12,70 | 8,48 | 11,81 | 8,71 |
| RF2 | 14,54 | 8,00 | 10,65 | 11,88 |
| RF3 | 12,27 | 8,12 | 10,29 | 8,84 |

Mốc phát hiện dùng thời điểm Docker ghi nhận container đã dừng tới log loại node. Ba mốc sau tính từ lệnh bật lại, không cộng dồn. Thời gian 10,65 giây của RF2 là phép kiểm tra sau bật, không phải thời gian gián đoạn. Số liệu phản ánh cấu hình heartbeat rút ngắn của Phase 1.

**Bản sao nền.** Ngay khi dừng, dựa trên vị trí đã xác minh, RF2 thiếu một bản ở 6 block mỗi lượt. Trước khi node được bật lại, NameNode đã ghi nhận 6 vị trí mới trên hai node sống, lần cuối sau log loại node 1,587 và 1,590 giây. Khi node cũ quay lại có thể tạm thời có bản sao dư, vì vậy mốc kiểm tra sau bật chờ số lượng trở về đúng RF. RF3 còn 2 bản của cả 12 block, thiếu một bản mỗi block cho tới khi có node thứ ba. Không có block nào thiếu bản sao sau khi khôi phục ở cả 6 lượt.

## 4. Kết luận cho A2

Nếu mục tiêu là tiếp tục đọc khi một DataNode dừng, **RF2 kèm retry loại trừ node lỗi là phương án HDFS nên ưu tiên thử tiếp**. Nó cần khoảng 52,12 MB cho bộ này, so với 78,18 MB của RF3. RF3 giữ hai bản sống ngay sau sự cố, hữu ích khi cần thêm dự phòng trong lúc sửa chữa. Phép đo không kiểm chứng tình huống mất hai node. RF1 chỉ nên cân nhắc khi có thể chấp nhận ngừng truy cập hoặc tạo lại dữ liệu.

Kết quả không làm thay đổi đề xuất Local Parquet của Phase 1 cho máy đơn. Ba container vẫn chia sẻ máy vật lý, có một NameNode và dùng lại ổ của node dừng. Chưa đo hỏng ổ vĩnh viễn, hỏng máy chủ hoặc mạng liên máy. Không thay đổi pipeline A2.
