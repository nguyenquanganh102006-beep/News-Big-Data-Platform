# Phase 7.7.5 · Tra cứu chi tiết từ MongoDB

[Serving API](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/serving.py) tra cứu chi tiết và [Analytics API](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/analytics.py) tổng hợp thống kê từ cùng MongoDB Gold. Mỗi yêu cầu đọc một snapshot. Hai yêu cầu riêng có thể thấy hai revision nếu có commit xen giữa. Xem [kiến trúc vận hành](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/docs/phase7/runtime_simplification.md).

## Đường đọc

Tất cả truy vấn dùng HTTP GET và trả JSON UTF-8. Trường `revision` ở cấp ngoài cùng là revision Gold của toàn bộ phản hồi. Revision bên trong mỗi tài liệu cho biết lần ghi cuối của tài liệu đó.

| Đường dẫn | Kết quả |
|---|---|
| `/health` | Kiểm tra đọc được `head` của Gold và trả `status=ready` |
| `/revision` | Revision hiện tại |
| `/events/{event_id}` | Bài đại diện, thời gian, vị trí, thương vong, số bài và lý do cần xem xét |
| `/events/{event_id}/members` | Danh sách `article_key`, quyết định ghép, điểm và phiên bản đối sánh |
| `/articles/{article_key}` | Bản ghi `catalog`, bài Gold `article`, liên kết `membership` và trạng thái `review` |
| `/articles/{article_key}/provenance` | Tham chiếu Bronze và Silver, fingerprint, nguồn và phiên bản xử lý đã lưu |
| `/reviews?status=pending` | Danh sách yêu cầu xem xét đối sánh, mặc định `pending` |

Một bài thông thường có thể chỉ tồn tại trong catalog. Khi đó `article` là `null`. Review đối sánh và nhãn phân loại `uncertain` là hai thông tin riêng. Hiện bộ ghi Gold chỉ duy trì review còn chờ. Truy vấn `status=resolved` có thể trả danh sách trống. Nếu bài lịch sử thiếu tham chiếu Silver hay Bronze, API giữ trường trống hoặc vắng theo dữ liệu gốc.

## Phân trang và tính nhất quán

Mỗi yêu cầu dùng một phiên đọc MongoDB với `snapshot=True`. Các truy vấn đọc `head` và tài liệu của yêu cầu cùng nhìn thấy một trạng thái. Có thể truyền `?revision=R` khi đi từ trang chi tiết đến trang thành viên để kiểm tra xem Gold đã thay đổi chưa.

Hai đường danh sách nhận `limit` từ 1 đến 100, mặc định 25. Các mục sắp theo khóa bài tăng dần. Khi còn dữ liệu, truyền lại giá trị `next_cursor` vào `cursor` của cùng đường dẫn và cùng bộ lọc trạng thái. Cursor mang revision, phạm vi và khóa cuối trang. Cursor chỉ phục vụ định vị trang. Việc phân quyền cần lớp xác thực riêng.

| HTTP | Cách xử lý |
|---|---|
| 400 | Sửa tham số, kích thước trang hoặc cursor |
| 404 | Kiểm tra ID và đường dẫn |
| 409 | Gold đã sang revision mới. Tải lại chi tiết và bắt đầu từ trang đầu |
| 503 | Kiểm tra kết nối MongoDB và trạng thái khởi tạo Gold |

## Chạy trong môi trường thử nghiệm

Image ứng dụng cần có mã `phase7.serving`, PyMongo và hai biến môi trường `PHASE7_MONGO_URI`, `PHASE7_MONGO_DB` cùng namespace của Stream. Trong container, dùng `python -m phase7.serving` để lắng nghe trên cổng 8092. Chỉ công bố cổng cho máy cục bộ, ví dụ `127.0.0.1:18092:8092`. Khi chạy Python trực tiếp trên máy, truyền `--host 127.0.0.1`. Cấu hình thử nghiệm chưa cung cấp xác thực HTTP.

API giới hạn các trường trả về, bỏ userinfo, query string và fragment của URL bài báo. API không trả cấu hình kết nối, dữ liệu thô, toàn bộ payload trích xuất hay nội dung ngoại lệ của driver.

Kiểm thử ngoại tuyến bằng `python -m unittest phase7.test_serving`. Các test dùng cơ sở dữ liệu mô phỏng để kiểm tra đọc cùng phiên, phân trang, đổi revision, tra cứu bài chưa ghép và xử lý lỗi. Trên replica set thử nghiệm, 7 tuyến API và trang kết quả tiếp theo đều trả HTTP 200 tại revision 33. Xem [kết quả](phase77/serving.json).
