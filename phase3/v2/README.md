> Bản thử có L1 đã được lưu để đối chiếu. [Phiên bản A2 hiện hành](a2/README.md) dùng 265 lượt và tham chiếu trực tiếp A2.

# Phase 3 V2 · Đánh giá trước khi đo chính thức

V1 dừng theo yêu cầu ở 231/265 lượt. Quix Normal lần hai bị ngắt khi chưa hoàn thành. Giữ bộ cũ tại [báo cáo V1](../reports/official/analysis.md) và [kết quả mở rộng V1](../results/extension/). V2 dùng cùng máy, cùng Kafka, HDFS 3 DataNode RF2, ORC Snappy, CPU tối đa 8 và RAM 5 GiB cho cả cây tiến trình. Phần CPU khác V1 nên phải so sánh thêm cùng engine ở 4 và 8 CPU.

## Kiểm tra kiến trúc và đề xuất

V1 cho phép một partition. S0 gọi lại bộ kiểm tra chữ ký trên hàng nghìn bài dù gần như không có ứng viên. S1 chỉ song song phần đầu. Quix chạy một consumer, tắt changelog. Spark xử lý một partition rồi trả từng dòng cho driver. Flink chỉ có một khóa partition và đợi HTTP từng bài. Ở Normal lần đầu, cả năm đều chỉ ghi được 78–79 trong 120 tin trước khi ngừng phát. Trên S0, trung bình 1.093 ms tìm ứng viên L1 và 525 ms quyết định. Tăng số worker riêng ở bước trích xuất sẽ khó loại bỏ phần chờ này.

| Engine | Luồng V2 dự kiến | Phần kiểm soát xung đột |
|---|---|---|
| S0 | Kafka → poll theo lô → chỉ mục trong bộ nhớ → ORC → DuckDB | Một tiến trình, xác nhận Kafka sau ghi |
| S1 | Kafka → pool chuẩn hóa, trích đặc trưng → đối chiếu theo thứ tự → ghi ORC song song | Chỉ chuyển bài mới qua IPC, không sao chép lịch sử |
| S2 | Kafka → nhiều Quix consumer → state theo khóa và changelog → hàng đợi bền vững → ghi theo lô | Trạng thái Quix chỉ phục vụ khóa cục bộ, ứng viên tra toàn cục |
| S3 | Kafka → Spark micro-batch → executor theo partition → gom lô → hàng đợi bền vững → ORC | Không suy ra đúng nghiệp vụ từ checkpoint |
| S4 | Kafka → nguồn song song → keyed state → gửi theo lô → xử lý Python → ORC | Không dùng ID sự kiện chưa biết để phân vùng |

**Hợp đồng đối chiếu.** Khóa bài dựa trên nguồn và URL. Thứ tự chuẩn là sequence của producer, kể cả tin đến muộn. L1 tra 24 giờ, L2 tra 4 giờ về trước, Batch lịch sử 72 giờ. Từ chối dùng vector TF-IDF cũ vì thay corpus làm đổi IDF. Nếu có cặp qua chặn, vẫn fit trên toàn cửa sổ tương ứng. Giữ filter, ngưỡng, mô hình và cập nhật sự kiện A2. Đối chiếu V1 tuần tự trên cùng thứ tự và snapshot bằng hash Silver, thành viên thay cho event ID, metadata, liên kết và review. Đây là kiểm tra tương đương, không thay thế tập nhãn con người.

Chữ ký L1 và tỉnh khi ghép sự kiện có thể nằm trên các partition khác nhau. Phân mảnh độc lập theo URL sẽ bỏ sót các bản sao hoặc tạo hai vụ. Vì vậy chỉ điều phối thứ tự cập nhật phần trạng thái phụ thuộc, cho phép chuẩn hóa và xuất tệp chạy song song. Với cơ chế nhận qua nhiều partition, lưu trước vào hàng đợi bền vững để không khóa consumer khi chưa nhận tin ở partition khác. Độ trễ luôn tính đến commit đầu ra nghiệp vụ, kể cả thời gian xếp hàng. Bảo đảm cần kiểm tra là ghi hiệu dụng một lần khi replay trên ổ đĩa còn nguyên, không tuyên bố giao dịch nguyên tử giữa Kafka, HDFS và DuckDB.

## Điều kiện quyết định

Loại cấu hình sai kết quả, mất bản tin hoặc vượt giới hạn tài nguyên. Với từng engine, pilot dùng cùng số cấu hình, ưu tiên kết quả đúng, tỷ lệ theo kịp lịch phát, P95, lag và tài nguyên. Pilot không chứng minh tải dài hạn. Giữ hai lần lặp mỗi kịch bản, riêng B0 ba lần. B3 phân tích B7, không chạy hoặc cộng điểm lần hai.

| Góc nhìn | P95 B1 | CPU và RAM B1/B6 | Phục hồi B5 | Tỷ lệ P95 B4 lớn/nhỏ | P95 burst 500 | Mức B7 ổn định |
|---|---:|---:|---:|---:|---:|---:|
| Hiện tại | 30 | 25 | 20 | 10 | 10 | 5 |
| Tải cao | 10 | 15 | 15 | 15 | 15 | 30 |
| Tiết kiệm và vận hành đơn giản | 15 | 30 | 15 | 5 | 5 | 5 |

Ở hàng cuối, 25 điểm còn lại dành cho đơn giản vận hành. Trừ 5 điểm mỗi loại phụ thuộc phát sinh trong triển khai gồm JVM, cầu nối liên tiến trình ngoài framework, changelog, checkpoint riêng và pool ngoài framework. Chi phí khác chuẩn hóa min–max đảo chiều, đồng hạng cùng 100. Tài nguyên lấy trung bình điểm CPU giây/bài B1 và RAM rỗi B6. Phục hồi dùng trung vị thời gian tới đầu ra mới sau lỗi. B7 lấy mức cao nhất cả hai lần ổn định chia cho 10, nhận 0 điểm nếu đã thử đủ nhưng không đạt. Thiếu dữ liệu thì chưa xếp hạng. Chỉ công bố đề xuất cuối sau khi được duyệt chạy chính thức.
