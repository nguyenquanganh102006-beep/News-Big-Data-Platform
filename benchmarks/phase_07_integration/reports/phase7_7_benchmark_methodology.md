# Phương pháp đo Phase 7.7

Mỗi lượt dùng Compose project riêng, volume rỗng trừ bản sao model đã có, không chạy collector lấy tin mới. Dùng cùng fixture và cấu hình nghiệp vụ. Ghi rõ kết quả phụ thuộc truy cập trang bài viết khi bổ sung nội dung. Phải đối chiếu fingerprint và đầu ra trước khi kết luận về tốc độ. Tách lượt có thay đổi giới hạn tài nguyên. Báo cáo Phase 7 trước đây chỉ dùng tham khảo.

## Lượt baseline S

Dùng `phase7.prepare_rss_fixture` như [Phase 7.6](phase7_6_system_benchmark.md), 1.000 bài, SHA-256 `f2c6e3c663039262089519664d07c445608321f142b9ba20be70a41526d6da07`. Đặt `PHASE77_PROFILE=1` trước khi tạo container. Gán `COMPOSE_PROJECT_NAME` riêng bắt đầu bằng `a2phase7-bench-`. Dùng file Compose, quy trình build JAR và submit của [hạ tầng](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/infra/phase7/README.md). Khởi động các dịch vụ stream và analytics, kiểm tra Flink RUNNING, queue rỗng, MongoDB và DuckDB cùng revision 0. Tránh chiếm cổng của stack khác.

Chạy hai lệnh đo song song từ thư mục gốc với PYTHONPATH gồm src. Sau khi queue trống và dữ liệu đã hiện, đóng gói trước khi dừng stack. Dùng tên mới cho mỗi lượt.

```powershell
.venv/Scripts/python.exe -m phase7.profile_resources --project $env:COMPOSE_PROJECT_NAME --duration 2000 --interval 5 --output data_artifacts/phase77/baseline01.jsonl
.venv/Scripts/python.exe -m phase7.system_benchmark measure --project $env:COMPOSE_PROJECT_NAME --fixture data_artifacts/phase7-rss1000.json --output data_artifacts/phase77/baseline01.json --timeout 3600
.venv/Scripts/python.exe -m phase7.profile_report data_artifacts/phase77/baseline01.json --project $env:COMPOSE_PROJECT_NAME --output docs/phase7/phase77/baseline01 --commit $commit
```

Bộ đo dùng Docker SDK cho Python. Giữ log Docker đến khi xuất xong. Thời gian từng bước là wall-clock. CPU đo trên thread gọi, có thể thiếu thread native. CPU container đo bằng chênh lệch bộ đếm giữa hai mẫu. Thời gian ngoài CPU gồm cả đợi I/O, lập lịch và throttling. Dùng bộ đếm đĩa và mạng để đối chiếu. BSON là kích thước tài liệu logic, không gồm header mạng. Pika gộp gửi và chờ confirm. Các bước con như filter nằm trong features, không cộng hai lần. Thời gian chờ queue của nhiều bài chồng lấn nhau. Chỉ tính tỷ trọng trên các bước không lồng nhau của cùng worker. Freshness từ timestamp ghi vào giao dịch MongoDB đến lần đầu API quan sát revision, có sai số polling và thời gian giao dịch. P99 chỉ hiện từ 1.000 mẫu.

## Dữ liệu S, M và L

Chạy `python -m phase7.profile_fixtures` với PYTHONPATH chứa src. Script kiểm tra checksum và từ chối ghi đè khi nội dung khác. Dữ liệu gốc ở máy đo. [Manifest](phase77/datasets.json) tổng hợp 316 tệp Bronze từ 29/11 và 01/12/2026.

| Tập | Khóa khác nhau | Quan sát | Phiên bản văn bản bổ sung | Bài tai nạn tham chiếu |
|---|---:|---:|---:|---:|
| S | 1.000 | 1.000 | 0 | Xem manifest |
| M | 5.000 | 5.022 | 15 | 112 |
| L | 10.000 | 10.996 | 81 | 199 |

M và L giữ nguyên các quan sát lặp cho từng khóa được chọn, mỗi tập có ba sự kiện nhiều bài theo kho lịch sử. L có 439 khóa chưa có nhãn tham chiếu. Ước lượng độ trễ dựa vào thứ tự thời gian xuất bản chỉ dùng mô tả dữ liệu. Cờ late thực do Flink quyết định. Tốc độ tính riêng trên số khóa, số lần quan sát và số message commit.
