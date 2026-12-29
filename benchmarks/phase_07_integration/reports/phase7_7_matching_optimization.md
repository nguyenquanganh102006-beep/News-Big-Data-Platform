# Phase 7.7.2 · Giới hạn dữ liệu đầu vào matching

Ở lượt S, 1.000 bài đều phải dựng cơ sở dữ liệu tạm dù chỉ 20 bài là tin tai nạn. Việc dựng và nạp dữ liệu mất 287,78 giây. Đọc từ MongoDB mất thêm 9,39 giây, trả về 28.723 tài liệu với tổng kích thước BSON 174.146.815 byte. Vì vậy giảm số lần chuẩn bị quan trọng hơn chỉ giảm thời gian truy vấn.

## Hợp đồng đọc

MongoDB vẫn quyết định revision. Mỗi lần chuẩn bị dùng bản ghi catalog của khóa bài làm mốc. Khi đến lượt ghi, một giao dịch snapshot kiểm tra catalog còn khớp, đọc revision cùng các tài liệu cần thiết và từ chối đề xuất đã cũ. Bước ghi dùng CAS trên revision toàn cục. Không giữ cache quyết định ghép qua revision.

| Tình huống | Dữ liệu đọc và xử lý |
|---|---|
| Quan sát không đổi | Giữ nhãn và kết quả đối soát. Cập nhật quan sát như trước |
| Bài thường chưa từng là thành viên hoặc review | Kiểm tra theo khóa. Không tạo DuckDB tạm vì A2 không có bài nào cần thêm hoặc rút |
| Bài tai nạn mới | Chuẩn bị bài bằng adapter A2. Lấy tất cả sự kiện cùng province, kể cả null, theo thời gian anchor trong [t − 4 giờ, t]. Lấy đủ liên kết và thành viên của từng sự kiện, kể cả thành viên ngoài cửa sổ |
| Phiên bản mới thay đổi bài đã có trong Gold | Nạp đủ bốn bảng matching. Khi rút anchor, thành viên còn lại có thể được ghép lại ngoài phạm vi của bài mới |
| Batch | Chỉ đọc catalog và extracted theo khóa đầu vào gồm cả ngữ cảnh. Giữ đủ bốn bảng matching để L1, L2, promotion, merge, split và xử lý muộn không mất phụ thuộc. Cửa sổ 72 giờ và chu kỳ 24 giờ giữ nguyên |

Chỉ mục ghép dùng province và anchor_published_at. Dùng thời gian UTC do bộ chuyển đổi hiện hành ghi. Cửa sổ MongoDB là bước lấy ứng viên, mọi quyết định vẫn do MatchingService tính. Phải có đủ thành viên và anchor trước khi tạo diff. Dòng ngoài phạm vi không được dùng làm căn cứ tạo tombstone. Khi dữ liệu bị thiếu, worker trả lỗi và giữ khả năng phát lại.

Các kiểm thử trong [test_scoped.py](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/test_scoped.py) bao gồm biên đúng 4 giờ, tương lai, tỉnh trống, thành viên, review và thay đổi catalog đồng thời. Kết quả A2 đối chiếu trên cùng fixture. Cần đo riêng trên kho lịch sử lớn ở B4 vì đường cập nhật bài đã có và Batch vẫn đọc đủ dữ liệu matching.

## Kết quả trên pilot 32 khóa

[Chạy cặp cùng revision](phase77/scope_pair.json) dùng các bản ghi Silver bất biến và database MongoDB tạm. Hai cách đọc luân phiên đi trước tại mỗi revision. Chỉ sau khi cả hai đề xuất khớp với A2 mới phát lại ChangeSet đã ghi. Các collection và lịch sử ChangeSet cuối cùng khớp với nguồn.

| Tổng 32 bài | Đọc đầy đủ | Đọc giới hạn |
|---|---:|---:|
| Document trả về trong snapshot | 48 | 0 |
| Byte BSON tài liệu | 196.734 | 0 |
| Thời gian snapshot | 253,34 ms | 257,88 ms |
| Chuẩn bị matching | 3.075,70 ms | 148,22 ms |
| Tổng thời gian tạo đề xuất, gồm chuẩn bị | 5.987,98 ms | 383,57 ms |
| Lần bỏ qua DuckDB | 0 | 30 |

Các khóa đều mới và hai bài tai nạn không cần nạp thành viên cũ. Số 0 không bao gồm document head, header, truy vấn kiểm tra tồn tại và đọc trước catalog. Vẫn có I/O và thời gian giao dịch. Mẫu này **chưa đạt tiêu chí giảm thời gian đọc snapshot**. Cần B4 để kiểm tra khi có nhiều ứng viên thật.

[Đo tích hợp sau thay đổi](phase77/scope01.json) cho 1,577 commit/s, P95 tới API 21,677 giây, kết quả kiểm tra khớp. Lượt thắng pilot trước đó đạt 1,937 commit/s. Chưa có bằng chứng tăng tốc toàn hệ thống từ hai lượt ngắn. Tổng thời gian công bố manifest và shard của các thread là 8,77 giây, có chồng lấn.

Lệnh `python -m phase7.check_scope --isolated --database sweep77_3dedb6dc10af48bb` chạy trong mạng Compose với PHASE7_HDFS_ROOT trùng tên database có dấu / ở đầu và PHASE77_PROFILE=0. Để tái lập ở máy khác, thay bằng namespace của lượt tuần tự mới. Dùng `phase7.profile_step` với cùng JAR pilot và image chứa thay đổi để đo tích hợp.
