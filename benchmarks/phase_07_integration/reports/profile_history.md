# B4 · Chuẩn bị ba mức lịch sử

Đã chốt danh sách khóa từ snapshot song ngữ Phase 6 `20261201_101702_b5297a0d`.
Các số dưới đây là số dòng **được chọn tại nguồn**. Chưa đo tốc độ streaming hay xác nhận số dòng đã nạp vào MongoDB và HDFS.

| Lịch sử trước 01/12/2026 UTC | Silver catalog | Silver extracted | Gold articles | Gold events | Liên kết | Chờ duyệt |
|---|---:|---:|---:|---:|---:|---:|
| 7 ngày | 42.484 | 489 | 449 | 200 | 203 | 246 |
| 90 ngày | 143.369 | 1.749 | 1.693 | 817 | 846 | 847 |
| Toàn bộ đủ điều kiện | 235.369 | 3.274 | 3.181 | 1.483 | 1.519 | 1.662 |

Mỗi mức dùng cùng 224 bài RSS ngày 01/12 UTC của tập S, theo thời điểm xuất bản rồi khóa bài. Hai khóa có trong Gold tham chiếu. Vì chỉ có hai khóa như vậy, cần báo riêng số lần thực sự chạy matching và số ứng viên trước khi diễn giải độ trễ. Nếu không có đủ lần chạy matching thì chưa thể kết luận về chi phí chấm điểm.

## Tái lập

Tại thư mục gốc với dữ liệu Phase 6 và tập S sẵn có, chạy trong PowerShell

```powershell
$env:PYTHONPATH = "src;tests"
.venv/Scripts/python.exe -m phase7.profile_history
.venv/Scripts/python.exe -m unittest phase7.test_profile_history
```

Script kiểm tra checksum nguồn, quan hệ thành viên và khóa đại diện sự kiện. Chỉ lấy bản ghi có thời điểm xuất bản trong cửa sổ bên trái, loại thời điểm trống, khóa của luồng mới và mọi thành viên của sự kiện bị cắt qua biên. Cả Silver và Gold phải thỏa điều kiện thời gian với bài có ở cả hai. Các tập khóa lồng nhau. Đây là phân chia theo thời gian xuất bản trên snapshot đã tổng hợp, không tái dựng trạng thái thu thập từng giây.

Giữ cục bộ `data_artifacts/phase77/B4-*-keys.json` cùng `B4-live.json`. Chỉ [manifest tổng hợp](phase77/profile_history.json) được đưa lên Git. Script từ chối ghi đè nếu nội dung thay đổi.

Trước khi đo, cần dùng các khóa để nạp bản ghi đầy đủ từ nguồn vào từng môi trường riêng với HDFS RF2. Đối chiếu lại số dòng, SHA-256 danh sách khóa và tính toàn vẹn của sự kiện. Tách thời gian chuẩn bị khỏi thời gian phát 224 bài. Báo riêng độ trễ đọc snapshot, số tài liệu đọc, truy vấn ứng viên, chấm điểm và throughput cho từng mức.
