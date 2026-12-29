# Phase 7.7.1 · Điều phối Streaming

## Điều cần giải quyết

Ở 296 request đầu của baseline, worker xử lý khoảng 206 giây trong 206,9 giây HTTP tích lũy. Trong đó có 76 giây công bố Silver và 42,8 giây chuẩn bị matching. Vì vậy giảm số lần HTTP chỉ giải quyết phần nhỏ. Thiết kế cần cho phép worker chồng lấn các công việc độc lập mà vẫn giữ quyết định ghép sự kiện tuần tự. Các số trên là quan sát giữa lượt, không dùng tính speedup.

## Đường xử lý thử nghiệm

1. Một nguồn RabbitMQ cấp số thứ tự khi giữ checkpoint lock. Kênh chỉ nhận tối đa 64 delivery chưa ACK. Nguồn dừng lấy thêm khi đã giữ 16 MiB, có thể vượt ngưỡng tối đa một bản tin. Mỗi bài tối đa 8 MiB.
2. Flink lấy thời gian xuất bản trước khi phân luồng. Watermark chậm 5 phút, idle 1 phút. Trạng thái theo article key giữ mốc xuất bản lớn nhất với TTL 4 ngày. Đây là phần chạy được ở parallelism 1, 2 hoặc 4. Bài đến muộn vẫn được chuyển tiếp.
3. Một operator sắp lại theo thứ tự nguồn. Chỉ gửi dãy liên tiếp khi đủ số lượng, đủ byte, hết thời gian chờ hoặc trước khi xác nhận checkpoint. Giới hạn một request là 16 MiB và 64 bản tin. Định dạng mỗi bản tin gồm độ dài uint32 big-endian, byte đánh dấu đến muộn và nguyên văn payload.
4. Python kiểm tra toàn bộ khung rồi dùng pool 1–4 thread sống lâu. Các key khác nhau được chuẩn hóa, phân loại, trích xuất và ghi Silver song song. Gặp lại key hoặc message ID thì hoàn thành nhóm trước. Khóa theo nguồn bảo vệ tệp cache thân bài. Các thread có session WebHDFS riêng.
5. Tại đường commit tuần tự, worker đọc lại snapshot Gold. Nếu catalog của bài đã đổi thì tính lại phần chuẩn bị. Nếu revision thay đổi trong lúc matching thì tính lại đề xuất trước khi commit. Mỗi bài vẫn có revision và ChangeSet riêng. Streaming giữ cửa sổ 4 giờ và không chạy L1.
6. Worker trả 204 sau khi mọi bài đã ghi bền vững hoặc được cách ly. Khi gặp lỗi, chờ các tác vụ đang chạy dừng và trả lỗi để Flink phát lại. RabbitMQ chỉ nhận ACK sau checkpoint hoàn tất. Checkpoint có khoảng trống thứ tự phải thất bại.

S4 ở Phase 3 dùng state và timer theo khóa để gom lô. Với Gold dùng chung, hai khóa có thể cùng sửa một sự kiện. Vì vậy bước cập nhật sự kiện ở đây dùng một thứ tự chung. Chỉ lưu buffer vào checkpoint mà chưa đẩy xuống Gold sẽ cho phép ACK quá sớm.

## Điều khiển

| Biến | Vai trò |
|---|---|
| PHASE77_BATCH_SIZE | 0 giữ luồng cũ, từ 1 đến 64 dùng khung gộp |
| PHASE77_FLUSH_MS | Thời gian chờ mục tiêu, mặc định 250 ms |
| PHASE7_STREAM_PARALLELISM | Số tác vụ đánh dấu đến muộn |
| PHASE77_SLOTS | Slot trên TaskManager, ít nhất bằng parallelism |
| PHASE77_WORKERS | Số thread chuẩn bị dữ liệu |
| PHASE77_STREAM_CPU và PHASE77_STREAM_MEMORY | Giới hạn riêng của container worker |

Chưa chọn cấu hình vận hành. Cần chạy pilot và kiểm tra khôi phục trên stack thật. Test Java độc lập ở [BatchHarness](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/flink/src/test/java/org/newsplatform/BatchHarness.java) và kiểm tra Python ở [test_frames](https://github.com/nguyenquanganh102006-beep/News-Big-Data-Platform/blob/5c7e4d9ef6386f3cc0c03c3265f6355e9a2b6bec/phase7/test_frames.py).

## Thử nghiệm ban đầu

[Kiểm tra MongoDB](phase77/check_dispatch.json) đối chiếu đường tuần tự và bốn worker trong hai database tạm. SHA-256 khớp cho sáu collection, lịch sử ChangeSet và Silver ở revision 7. Mỗi bên có ba khóa catalog, hai bài tai nạn, một sự kiện, một liên kết và một bài review. Nhánh song song gặp xung đột đã chủ động tạo tại revision 2, xử lý lại thành công. Bốn lần ngắt trước và sau hai bước ghi được mô phỏng bằng ngoại lệ. Cần kiểm tra lỗi tiến trình thật riêng trong B6. Phép thử dùng MongoDB thật, ORC trong bộ nhớ và không tải thân bài.

[Kiểm tra A2](phase77/check_parity.json) xác nhận từng bản ghi qua ba lần ghi Streaming và một lượt Batch với một bài trùng. FastEmbed báo metadata của cache cục bộ chưa khớp khi chạy offline. Model vẫn nạp và luồng hoàn tất.

Pilot dùng 32 khóa cùng ngày từ tập S, sắp theo thời gian, tắt tải thân bài ở cả hai đường. Chạy với bốn slot, giới hạn worker 2 CPU và 1280 MiB. Không dùng tỷ lệ so với baseline 1.000 bài để công bố speedup. Từng lượt có namespace HDFS, MongoDB và DuckDB riêng. Kiểm tra checkpoint sau khi hàng đợi trống, so sánh nhãn, evidence, ID, thứ tự, membership và lịch sử thay đổi. Chọn lần lượt parallelism, worker, kích thước và timeout. Trong nhóm cách tốc độ cao nhất không quá 5%, ưu tiên P95 thấp rồi đến RAM và CPU.

```powershell
.venv/Scripts/python.exe -m phase7.profile_sweep --project a2phase7-bench-sweep77 --execute --jar phase7/flink/target/phase7-batch77.jar --output data_artifacts/phase77/pilot01
```

## Kết quả pilot 11/11

[Thông số và kết quả](phase77/pilot01/summary.json) · [Dữ liệu từng lượt](phase77/pilot01/trials.jsonl.gz). Mỗi dòng là một lượt trên 32 khóa, không nhân bản dòng thắng khi chuyển nhóm. Mỗi lượt hoàn tất checkpoint sau khi queue trống, cùng 2 bài tai nạn, 1 liên kết, 1 sự kiện và 1 bài chờ duyệt. Digest các trường kiểm tra khớp. Mẫu nhỏ, chỉ một lần đo mỗi cấu hình, có kiểm thử cục bộ trên host trong lúc chạy. Không suy ra mức tăng chính thức hoặc dự báo tải dài hạn.

| Parallelism | Worker | Số bài/đợt | Flush ms | Commit/s | P95 tới API (s) | RAM GiB | Lõi CPU |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | Tuần tự | — | 1,083 | 30,47 | 2,41 | 2,86 |
| 1 | 2 | 16 | 250 | 1,622 | 21,35 | 2,44 | 2,93 |
| 2 | 2 | 16 | 250 | 1,461 | 24,41 | 2,46 | 3,99 |
| **4** | **2** | **16** | **250** | **1,937** | **17,67** | **2,55** | **2,69** |
| 4 | 1 | 16 | 250 | 1,484 | 22,29 | 2,60 | 2,45 |
| 4 | 4 | 16 | 250 | 1,473 | 23,74 | 2,72 | 3,17 |
| 4 | 2 | 8 | 250 | 1,531 | 21,57 | 2,64 | 3,25 |
| 4 | 2 | 32 | 250 | 1,525 | 21,72 | 2,71 | 3,68 |
| 4 | 2 | 64 | 250 | 1,716 | 19,76 | 2,80 | 2,30 |
| 4 | 2 | 16 | 100 | 1,380 | 25,12 | 2,65 | 3,17 |
| 4 | 2 | 16 | 500 | 1,608 | 21,26 | 2,61 | 3,26 |

Chọn 4 tác vụ theo khóa, 2 worker, 16 bài và 250 ms để thử các bước tiếp theo. Cấu hình này có throughput cao nhất và P95 nhỏ nhất trong pilot. Tác vụ commit vẫn có parallelism 1. Tệp mã chạy đã được đóng gói trước khi bắt đầu, commit ff6a51e ghi nhận mã đó trong lúc các lượt còn lại đang chạy.
