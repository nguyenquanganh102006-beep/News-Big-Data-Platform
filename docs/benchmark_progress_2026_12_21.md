# Tiến độ benchmark ngày 21/12/2026

Tiếp theo [báo cáo ngày 20/12](benchmark_progress_2026_12_20.md). Các phép đo chạy cục bộ, mỗi lần một broker. Chưa thay đổi kiến trúc A2 đang dùng.

## P4 — 65 lượt đã đối chiếu

Bảng ghi trung vị của 5 lượt mỗi cấu hình. Redis gom tối đa 512 tin ở consumer. Cửa sổ 128 giới hạn số tin producer đang gửi và chưa nhận xác nhận. [Bảng tổng hợp](../benchmark/results/p4_screen_65_20261221.json) còn có 15 lượt Redis xử lý từng tin, tách riêng khỏi 50 lượt so sánh dưới đây.

| Tải | Chỉ số | Kafka | Redis gom lô |
|---|---|---:|---:|
| 1.000 tin, 5 tin/giây | p95 từ gửi đến dashboard (giây) | 5,126 | 5,115 |
| 10.000 tin, producer ban đầu | Tin/giây | 85,86 | 68,53 |
| 10.000 tin, cửa sổ 128 | Tin/giây | 86,29 | 88,27 |
| 50.000 tin, producer ban đầu | Tin/giây | 88,61 | 51,83 |
| 50.000 tin, cửa sổ 128 | Tin/giây | 89,55 | 90,68 |

Ở 50.000 tin với cửa sổ 128, Redis nhanh hơn 1,26% khi so hai trung vị. Khoảng bootstrap 95% cho mức cải thiện theo cặp trải từ −1,85% đến +5,94%. Chưa đạt mức cải thiện 15% để đề xuất đổi broker. Các đợt producer ban đầu và cửa sổ 128 chạy riêng, nên chỉ dùng sự khác biệt giữa hai đợt để định hướng kiểm tra.

[Cả 10 lượt](../benchmark/results/p4_bulk50_n5_v4_20261221.json) đều cho cùng kết quả batch và stream với 690 bài tai nạn, 349 sự kiện, 353 bài đã gắn và 337 bài chờ duyệt. Phát lại giữ nguyên kết quả. Lần từ chối khởi động do thiếu dung lượng và lần người dùng tạm dừng Kafka được lưu riêng. [Vòng 5](../benchmark/results/p4_bulk50_v4_r5_20261221.json) chỉ tính lượt chạy hoàn chỉnh sau khi khởi động lại broker.

## P6 — Ghi journal trong lúc nạp lịch sử

[Đối chiếu với lượt tuần tự](../benchmark/results/p6_replay_paced_20261221.json) cho cùng mã băm dữ liệu bài báo. Cả hai trường hợp kết thúc với 237.868 bài và 238 bản ghi cách ly. Mỗi trường hợp nhận 1.000 tin với tốc độ 5 tin/giây.

| Trường hợp | Tin gửi trước khi đọc hết lịch sử | Kết quả | p50 đến journal | p95 đến journal |
|---|---:|---|---:|---:|
| Gửi lại tin đã có trong 238.106 đầu vào | 498 | 1.000 giữ nguyên | 0,162 giây | 89,73 giây |
| Tách 1.000 tin khỏi lịch sử rồi gửi vào | 276 | 1.000 thêm mới | 0,046 giây | 45,27 giây |

[Trình đọc tuần tự](../benchmark/roles/replay_traffic.py) đọc hết lịch sử rồi mới lấy tin đang chờ. Thời gian chờ này nằm trong số đo. Số tin đến trong lúc đọc lịch sử khác nhau giữa hai lượt nên chưa thể kết luận xử lý tin trùng chậm hơn. Cần kiểm tra thêm thời gian đến dashboard và tính đúng của Gold ở các lượt chạy hỗn hợp.

## P6 — Kiểm tra cập nhật và phục hồi W5

[21 phiên bản dashboard](../benchmark/results/p6_w5_dashboard_20261221.json) đã qua đối chiếu. Batch, Lambda và Kappa cho kết quả Gold tương đương ở bảy bước gồm ghi lần đầu, sửa bài, tin đến muộn, rút bài, bản cũ đến sau, lỗi và khôi phục. Phép thử có tiến trình đọc dữ liệu dashboard đồng thời, chưa đo thời gian hiển thị trên trình duyệt.

## P6 — Nạp lịch sử cùng 1.000 tin mới

[Lượt Batch đầu tiên](../benchmark/results/p6_mixed_batch_holdout_20261221.json) nạp 237.106 tin lịch sử và 1.000 tin tách riêng, tốc độ gửi 5 tin/giây. Dashboard đọc được 3.227 bài tai nạn, trong đó 1.531 bài thuộc 1.495 sự kiện và 1.696 bài chờ duyệt. Kiểm tra từng mã bài cho thấy mỗi bài thuộc đúng một nhóm.

Cả 1.000 tin vượt 60 giây từ khi gửi tới lúc dashboard đọc được dữ liệu. [Phân tích thời gian](../benchmark/roles/replay_phase_report.py) theo cùng một tin ở vị trí p95 (offset 237.156) cho kết quả sau.

| Khoảng đo | Giây |
|---|---:|
| Gửi đến lúc bắt đầu dựng dữ liệu | 190,66 |
| Dựng dữ liệu, công bố và chờ lượt đọc | 1.245,13 |
| Đọc phiên bản và nạp dữ liệu dashboard | 3,39 |
| Tổng, làm tròn sau khi cộng | 1.439,18 |

Số đo áp dụng khi dựng lại toàn bộ lịch sử. Thời gian hiển thị giao diện trên trình duyệt nằm ngoài phép đo. Đây là một lượt kiểm tra chức năng, chưa đủ để xếp hạng kiến trúc.

### Kappa với 1.000 tin tách riêng

[Lượt Kappa](../benchmark/results/p6_mixed_kappa_holdout_20261221.json) công bố ba phiên bản. Mã băm câu trả lời cuối trùng với Batch cho các trường đã đối chiếu của bài báo, sự kiện, liên kết và danh sách chờ duyệt.

| Tin mới đã ghi | Bài tai nạn | Sự kiện | Đã gắn | Chờ duyệt |
|---:|---:|---:|---:|---:|
| 0 | 3.213 | 1.488 | 1.524 | 1.689 |
| 512 | 3.223 | 1.492 | 1.528 | 1.695 |
| 1.000 | 3.227 | 1.495 | 1.531 | 1.696 |

Cả 1.000 tin mất trên 60 giây để xuất hiện. Tin ở vị trí p95 (offset 237.668) mất 3.844,51 giây, gồm 2.441,98 giây trước khi bắt đầu dựng phiên bản chứa tin đó, 1.401,54 giây đến lượt đọc và 0,99 giây nạp dữ liệu.

[Chương trình thử nghiệm](../benchmark/roles/replay_serving.py) dựng lại Gold từ toàn bộ trạng thái đã ghi tại mỗi lần thay đổi dữ liệu. Kappa phải dựng ba lần còn Batch dựng một lần. Kết quả phản ánh cả lịch công bố và cách dựng Gold này. Cần đo thêm chi phí cập nhật gia tăng trước khi kết luận về độ trễ của kiến trúc.

### Lambda và đối chiếu cả ba kiến trúc

[Lượt Lambda](../benchmark/results/p6_mixed_lambda_holdout_20261221.json) có cùng mã băm danh sách khóa bài và kết quả dashboard với Kappa ở cả ba mốc. Kết quả cuối cũng khớp với Batch. Mỗi cấu hình mới chạy một lượt cho trường hợp này.

| Kiến trúc | Số phiên bản | p50 đến dashboard (phút) | p95 đến dashboard (phút) | Số tin vượt 60 giây |
|---|---:|---:|---:|---:|
| Batch | 1 | 22,49 | 23,99 | 1.000 |
| Kappa | 3 | 42,48 | 64,08 | 1.000 |
| Lambda | 3 | 40,73 | 58,04 | 1.000 |

Nhánh xử lý tin mới của Lambda ghi xong hai lô vào giây thứ 102,45 và 200,04 tính từ đầu lượt. Mỗi lô mất khoảng 0,25 giây sau khi nhận tin cuối cùng mới ghi xong. Tin đến sớm phải chờ đủ lô, nên p95 từ gửi đến ghi xong là 95,04 giây.

Ở tin có độ trễ đến dashboard tại p95 (offset 237.668), thời gian gồm 87,64 giây chờ ghi xong, 2.248,16 giây từ đó đến khi bắt đầu dựng phiên bản chứa tin này, 1.145,71 giây dựng, công bố và chờ lượt đọc, rồi 0,91 giây đọc dữ liệu. Các khoảng này cùng thuộc một tin. P95 từ gửi đến ghi xong tính trên cả 1.000 tin là phép đo riêng.

Trong [luồng Lambda đang thử](../benchmark/roles/replay_mixed.py), nhánh đọc lịch sử phải công bố xong phiên bản đầu trước khi hợp nhất hai lô tin mới lần lượt. Giảm kích thước lô có thể rút ngắn thời gian chờ đủ tin, nhưng cũng có thể làm tăng số lần dựng lại Gold. Nên đánh giá cập nhật gia tăng với cùng lịch công bố và kiểm tra độ tương đương ở từng mốc.

### Gửi lại 1.000 tin đã có trong lịch sử

[Đối chiếu cả sáu lượt](../benchmark/results/p6_mixed_comparison_20261221.json) đã qua kiểm tra. Với 238.106 tin lịch sử và 1.000 tin gửi lại, cả ba chiến lược ghi nhận 239.106 thông điệp, 237.868 bài duy nhất và 238 bản ghi cách ly. Cả 1.000 tin gửi lại đều giữ nguyên bài đã có.

| Kiến trúc | p95 từ gửi đến xác nhận trên dashboard (phút) | Số lần dùng lại Gold | Thời gian từ lúc bắt đầu công bố bản dùng lại đến đọc xong (giây) |
|---|---:|---:|---|
| Batch | 23,27 | 0 | Chỉ công bố một lần |
| Kappa | 21,45 | 2 | 2,95 và 2,36 |
| Lambda | 21,77 | 2 | 2,82 và 2,28 |

[Chi tiết từng phiên bản](../benchmark/results/p6_mixed_phases_20261221.json) xác nhận mã băm tệp Gold giữ nguyên trong mỗi lượt dùng lại. Cả sáu lượt có cùng mã băm kết quả dashboard cuối, cùng 3.227 bài tai nạn và 1.495 sự kiện. Độ trễ với tin trùng đo đến khi dashboard đọc phiên bản đã xử lý đến vị trí của tin trong nhật ký, kể cả khi nội dung hiển thị không đổi.

Trong cả sáu lượt, toàn bộ tin gửi lúc nạp lịch sử đều vượt 60 giây trước khi dashboard xác nhận. Chưa có cấu hình nào chứng minh được khả năng cập nhật trong một phút khi dựng lại lịch sử. Mỗi cặp kiến trúc và tình huống mới đo một lần. Các số liệu này dùng để kiểm tra chức năng và xác định nguyên nhân chậm, chưa dùng để chuyển luồng chính.

## P1 — Ghép sự kiện trên W4

[Vòng đầu](../benchmark/results/p1_w4_round1_20261221.json) dùng bộ Silver W4 cố định gồm 3.228 bài đủ điều kiện ghép. Đây là tập đầu vào riêng. P6 ở trên dựng lại dữ liệu từ lịch sử W3 và nhận được 3.227 bài tai nạn.

| Trạng thái lúc bắt đầu | Batch 48 giờ | Stream 24 giờ |
|---|---:|---:|
| Tiến trình mới, chưa nạp mô hình | 454,98 giây | 458,51 giây |
| Nạp mô hình với một văn bản mẫu | 455,11 giây | 457,35 giây |

Mỗi chế độ chạy trong tiến trình riêng. Việc nạp trước dùng một văn bản ngoài tập thử, không tạo sẵn véc-tơ cho 3.228 bài. Mã băm kết quả gán bài của từng chế độ giữ nguyên qua hai lượt.

Batch ghi nhận 1.496 sự kiện và Stream ghi nhận 1.518. Hai chế độ thống nhất ở 1.533 bài đã gắn, 1.673 bài chờ duyệt và toàn bộ 49 cặp bài cùng sự kiện. Stream tạo thêm 22 sự kiện đơn bài từ 22 bài Batch để chờ duyệt. Cần nhãn kiểm chứng để đánh giá quyết định nào đúng.

[Phép thử bổ sung](../benchmark/roles/matching_windows.py) đã xếp hàng để chạy Batch 24 giờ và Stream 48 giờ. Kết quả sẽ cho phép so sánh hai chế độ ở cùng cửa sổ và hai cửa sổ trong cùng chế độ.

### Kết quả đủ năm vòng W4

[10 lượt đã kiểm chứng](../benchmark/results/p1_w4_n5_20261221.json) gồm 5 lượt ở mỗi trạng thái mô hình. Mỗi lượt chạy cả hai chế độ trong tiến trình riêng, luân phiên thứ tự. Bảng ghi thời gian trung vị cho riêng bước ghép.

| Mô hình | Batch 48 giờ (giây) | Stream 24 giờ (giây) | Trung vị chênh lệch Stream trừ Batch theo cặp (giây) |
|---|---:|---:|---:|
| Chưa nạp | 456,45 | 463,40 | 6,77 |
| Nạp trước bằng văn bản mẫu | 452,97 | 459,15 | 6,28 |

Trong từng chế độ, kết quả gán của toàn bộ 3.228 mã bài trùng khớp qua 10 lượt và khớp với [lần thử ban đầu](../benchmark/results/p1_w4_pilot_assignments_20261220.json). Đúng 22 bài được Stream tạo sự kiện đơn bài trong khi Batch chờ duyệt. Với 12 bài, mọi ứng viên kích hoạt duyệt đều cách hơn 24 giờ. Với 10 bài còn lại, có ít nhất một ứng viên trong vòng 24 giờ. Chưa thể quy toàn bộ chênh lệch cho cửa sổ thời gian. Hai chính sách có kết quả nghiệp vụ khác nhau nên không dùng bảng này để chọn kiến trúc.

FastEmbed ghi cảnh báo kích thước tệp. Cả 7 tệp trong danh mục mô hình đều khớp kích thước và SHA-256 đã chốt. Năm đường dẫn trong metadata dùng dấu phân cách Windows. Sau khi đối chiếu theo đúng đường dẫn, cả 5 kích thước đều khớp. Giữ nguyên bộ mô hình trong suốt phép đo.
