# Phase 2 · Chọn engine Batch cho A2

**Đề xuất giữ B0, Python + Polars.** B0 hoàn tất cả tám lượt, có thời gian trung bình thấp nhất ở ba trong bốn tải và dùng ít giây CPU nhất trong từng tải có thể so sánh. Hadoop cũng đạt cả tám lượt. Multiprocessing và Spark đều gặp giới hạn RAM ở tải cao. Kết luận này áp dụng cho Batch gia tăng trên một máy, 4 CPU và 5 GiB RAM. Chưa đổi pipeline đang vận hành.

[Tiến độ](../progress.md) · [Dữ liệu thực tế](../workload.md) · [Manifest](../extended/manifest.json) · [Tái lập](../README.md) · [Môi trường](environment.json) · [32 JSON](raw/) · [CSV từng lượt, trung bình và độ lệch](summary.csv) · [Đối chiếu](correctness.md)

[Kiểm tra bổ sung bộ nhớ](retries.md) ghi nhận 7/7 lượt lỗi chạy thành công khi gỡ trần RAM riêng của Batch. Kết luận trong báo cáo này vẫn áp dụng cho ngân sách 5 GiB đã khóa.

## 1. Quyết định

| Cấu hình | Lượt đạt | Nhận xét vận hành | Quyết định |
|---|---:|---|---|
| B0 Python + Polars | 8/8 | Dùng luồng hiện có và các thư viện đa luồng. Không cần quản lý worker ngoài hay JVM | Giữ làm mặc định |
| B1 Multiprocessing + Polars | 4/8 | Quản lý pool, bản sao đối tượng và truyền dữ liệu giữa tiến trình. Lợi ích không lặp lại ở Backlog | Loại dưới hạn mức hiện tại |
| B2 Spark local[4] | 5/8 | Quản lý JVM, Python worker, partition và shuffle. Ba lần hết RAM | Chưa đủ độ ổn định |
| B3 Hadoop MapReduce | 8/8 | Thêm job JVM, mapper, reducer và tệp tạm. Đủ tính tương đương nhưng không thắng B0 theo thời gian trung bình trên tải nào | Phương án dự phòng để nghiên cứu |

**25 lượt hoàn tất đều khớp B0.** Kiểm tra gồm phiên bản, fingerprint, nhãn, trích xuất, quan hệ trùng, tập bài từng vụ, hàng đợi duyệt, thương vong và SHA-256 logic. Bảy lượt còn lại có bằng chứng Docker OOM, mã 137. Không có cặp thất bại nào được tính tốc độ trung bình. [Vòng v1](../report.md) giữ nguyên 16 lượt với hai worker, tách biệt khỏi v2.

## 2. Thời gian và tốc độ

Mỗi ô là giây Batch trung bình của hai lượt đạt, sau đó là số khóa mới hoặc thay đổi hoàn tất mỗi giây. Thông lượng là trung bình của hai tỷ số theo lượt. Chi phí khởi tạo tường minh và chuẩn bị snapshot ghi riêng. Các thao tác phát sinh trong lúc xử lý, gồm đọc ghi HDFS, khởi chạy worker, truyền dữ liệu, shuffle, commit và publish đều nằm trong đồng hồ Batch.

| Tải | Bài khử trùng | B0 | B1 | B2 | B3 |
|---|---:|---:|---:|---:|---:|
| Backlog Stress | 9.538 | **49,91 / 102,19** | 50,63 / 100,71 | 66,53 / 76,75 | 58,45 / 87,61 |
| Normal | 12.287 | 66,22 / 47,79 | **63,74 / 49,42** | 87,78 / 36,05 | 70,60 / 44,65 |
| High Load | 22.662 | **140,45 / 55,39** | 2 OOM | 2 OOM | 169,83 / 47,65 |
| Extreme Load | 62.015 | **195,95 / 38,20** | 2 OOM | 1 OOM, 1 đạt | 202,04 / 37,05 |

![Thời gian theo số bài thực sự khử trùng](scale.png)

![Thông lượng](throughput.png)

Không quan sát thấy điểm giao giữa Spark và Python. Spark chậm hơn ở cả hai tải có cặp hợp lệ. Ở Extreme, [lượt 2 Spark](raw/B2-extreme-2.json) xử lý đúng 62.015 dòng qua 8 task trên 4 worker trong 217,53 giây và đạt đỉnh 4,93 GiB. [Lượt 1](raw/B2-extreme-1.json) hết RAM sau khi hoàn tất tạo đặc trưng. Một lượt thành công không đủ để suy ra tốc độ ổn định hoặc dự báo điểm giao ở quy mô lớn hơn.

![Tỷ số thời gian B0 trên từng engine](speedup.png)

## 3. Khối lượng nghiệp vụ

[Kiểm kê sau Streaming](windows.json) xác minh số bài thực sự đi vào khử trùng bằng cách đọc Journal từ snapshot đã kiểm SHA-256. Cả bốn tải dùng lại 100% kết quả lọc và trích xuất trong cửa sổ, cần tính lại 0 bài ở hai bước đó. Chưa đo kịch bản đổi phiên bản bộ lọc hoặc mất cache.

| Tải | Chờ đối soát | Bài có thân / bài 72h | Tổng ký tự¹ | Lượt đọc dòng Silver | Dòng ghi lại | Bài đưa vào matching | Vụ Gold |
|---|---:|---:|---:|---:|---:|---:|---:|
| Normal | 3.146 | 6.523 / 12.287 | 25.279.585 | 28.406 | 15.776 | 37 | 125 |
| Backlog | 5.099 | 5.240 / 9.538 | 20.457.192 | 17.963 | 11.531 | 94 | 133 |
| High | 7.594 | 16.071 / 22.662 | 71.273.968 | 45.876 | 26.735 | 90 | 124 |
| Extreme | 7.485 | 12.377 / 62.015 | 47.257.315 | 160.460 | 88.744 | 617 | 255 |

¹ Tổng độ dài tiêu đề, mô tả và thân bài trước khi tách đặc trưng. Số bài matching là số bản tin đi vào hàm ghép, chưa đo số cặp bài với sự kiện ứng viên. Số dòng I/O bao gồm đọc nhiều phiên bản và ghi lại partition ngày. Trong JSON dùng `storage.read_rows` cho lượng đọc, `rows.content_dedup` cho kích thước cửa sổ, `rows.matching` cho bài ghép. Một số bộ đếm thời gian không nhận số dòng nên để giá trị mặc định 0.

**Backlog đo dồn tin.** Cửa sổ giữ nguyên của Phase 0.2 có 42 giờ dữ liệu mới và 30 giờ ngữ cảnh. Do đó lượng cần khử trùng nhỏ hơn Normal. High và Extreme được chọn trước theo cửa sổ gần P95 và P99 của toàn kho, mỗi tải có 24 giờ bài mới. Số bài thực tế tăng 1,84 và 5,05 lần so với Normal. Extreme có ít hơn 10 khóa so với kiểm kê mọi phiên bản do Journal xử lý lại ngày đăng.

**High có nhiều văn bản nhất.** Extreme có số bài gấp 2,74 lần High nhưng chỉ khoảng 20% có thân, so với 71% ở High. Điều này giúp giải thích vì sao RAM đỉnh và thời gian khử trùng không tăng theo số dòng. Extreme có 617 bài ghép vụ và thời gian matching B0 tăng lên 61,76 giây so với 14,27 giây ở High. Các cửa sổ khác cả nguồn, ngôn ngữ và tỷ lệ trùng. Không thể tách tác động nhân quả của số dòng từ bốn điểm đo.

## 4. Chi phí song song hóa

![Phân rã thời gian](stages.png)

Ở B0, khối độc lập tốn trung bình 6,81 giây tại Normal, 18,63 giây tại High và 16,71 giây tại Extreme. Phần quyết định trùng tương ứng là 39,45, 95,47 và 101,89 giây. Đây là phần tốn thời gian nhất. Chỉ chuyển khối độc lập sang worker giữ nguyên corpus TF-IDF, các điều kiện bảo vệ và thứ tự chọn bản gốc. Ghép vụ phải nhìn thấy các gán trước và Gold vẫn có một writer. Phần chung cũng dùng thư viện đa luồng.

![Tỷ trọng khu vực có thể giao worker](share.png)

- B1 giảm 2,48 giây trung bình ở Normal nhưng riêng khối đặc trưng mất 7,16 giây, cao hơn 6,81 giây của B0. Chênh lệch hai lượt B0 là 10,26 giây. Chưa chứng minh lợi thế do chia việc.
- Spark Normal khởi tạo 3,99 giây. Khối đặc trưng gồm phân vùng, tính toán và thu kết quả mất 15,32 giây. Shuffle trung bình 17,2 MB mỗi chiều. Truyền đối tượng Python và JVM có chi phí ngay cả trên một máy. Không có phép đo riêng để quy toàn bộ chênh lệch cho scheduler.
- Hadoop High có 4 mapper và 1 reducer, shuffle 283,5 MB mỗi chiều. Hai lượt mất 211,97 và 127,68 giây. Riêng khối đặc trưng mất 80,37 và 21,00 giây. Thời gian dao động lớn nên cần đọc cả hai lượt. Phần khởi chạy JVM của Hadoop nằm trong job.

![Khởi tạo và điều phối](dispatch.png)

## 5. Tài nguyên và giới hạn

![RAM đỉnh](ram.png)

Ở High, B0 dùng trung bình 145,33 giây CPU, 25,94% ngân sách 4 CPU và 4,50 GiB RAM đỉnh. Hadoop dùng 187,82 giây CPU, 28,58% và 4,64 GiB. Lượng ghi đĩa quan sát được lần lượt 185,73 MB và 1.314,31 MB, tệp tạm Hadoop đạt trung bình 903,92 MB. Ở Extreme, B0 sử dụng 32,92% và Hadoop 36,78% CPU. Ở Normal, Spark dùng 33,32% CPU và nhận 331,11 MB qua mạng kể cả loopback, so với 26,01% và 52,74 MB của B0. Độ trễ ghi đĩa và page cache có thể ảnh hưởng I/O. Các lượt OOM chỉ có quan sát dở dang, không coi mẫu cuối là đỉnh chính xác.

Giới hạn áp dụng cho toàn container xử lý. HDFS gồm 1 NameNode, 3 DataNode, RF2, ORC Snappy, giới hạn riêng. Bản sao được kiểm tra trước đo. Chính sách không xóa page cache và không làm nóng engine. Trong giai đoạn đầu v2 có tác vụ kiểm kê Bronze trên máy chủ ở ưu tiên thấp. Hai lần lặp không đủ loại bỏ tác động của tải nền.

Khi dựng High, giao dịch thử nạp toàn bộ 7.666 dòng mới gặp giới hạn DuckDB và được rollback. Nạp lại theo nhóm tối đa 512 dòng như Kafka consumer. Giữ đủ lịch sử, bài mới và giới hạn RAM. [Thời gian High](../high.json) chỉ bao gồm phần chuẩn bị tiếp sau rollback. Sự cố này xảy ra trước 32 lượt đo, tách riêng khỏi bảy lỗi OOM của engine. Lần dựng Extreme mất 625 giây, không cộng vào thời gian Batch.

Đây là một máy với Spark local và Hadoop LocalJobRunner. Chưa đo chuyển tải giữa nhiều máy, phục hồi khi worker chết hoặc độ trễ Streaming trong lúc đối soát. Cả bốn cùng dùng cơ chế Journal và commit của A2, chưa có thí nghiệm xác nhận khả năng phục hồi tự động. Đề xuất đánh giá mức chặn Streaming khi tích hợp. Không suy rộng kết quả sang lần nạp mới toàn lịch sử hoặc tải vượt P99.
