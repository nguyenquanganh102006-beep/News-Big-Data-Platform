# Phase 3 · Mở rộng B4 và tải liên tục 120 giây

## Phạm vi khóa trước khi chạy

Giữ 215 lượt của bộ gốc. Tách 50 lượt mới vào `results/extension`. Cùng máy, Kafka một partition, HDFS 3 DataNode RF2 ORC Snappy, DuckDB, cgroup processor 4 CPU và 5 GiB. Không áp dụng kết quả vào A2 đang vận hành. Các thư mục pilot, smoke và diagnostic không tham gia xếp hạng.

| Kịch bản | Bài lịch sử | Tin mới | Lịch gửi | Lượt |
|---|---:|---:|---|---:|
| B4 mở rộng | 5.000 và 20.000 | 20 | Cùng 20 tin của B4 cũ | 20 |
| B7 Normal | 5.000 | 120 | 1 tin/s × 120 s | 10 |
| B7 High | 5.000 | 600 | 5 tin/s × 120 s | 10 |
| B7 Extreme | 5.000 | 1.200 | 10 tin/s × 120 s | 10 |

Tổng 19.600 tin mới phát qua Kafka trong 50 lượt, gồm 19.200 của B7. Phần mở rộng cần ít nhất 60 phút phát tin B7. Trước khi đo, dự trù 65 giây/lượt B4 gồm khởi động, làm nóng, phục hồi, 20 tin và xác minh. Với B7, dự trù 165, 210, 345 giây/lượt theo mức tải. Tổng khoảng 142 phút chưa tính chuẩn bị, chẩn đoán và thử lại. Sau smoke trên 5.000 bài, nạp state mất 3,2–3,9 giây và riêng L1 có trung vị 0,92–0,96 giây/tin. Với chi phí tương tự trên tập hỗn hợp, cập nhật dự toán trước khi chạy chính thức thành 175, 720 và 1.400 giây mỗi lượt B7, cộng khoảng 22 phút B4, tổng gần 6 giờ 45 phút. Bài hỗn hợp có thể khác đáng kể về chi phí quyết định TF-IDF. Đây là dự toán, không phải số đo B7.

## Thứ tự thực hiện

Theo yêu cầu lúc 19h11, ưu tiên cả 30 lượt B7 trước khi tiếp tục B4. Đã lưu chín lượt đạt ở mức 5.000. Runner đã in tên lượt S4 thứ hai (978849da440f) khi dừng để đổi thứ tự, chưa có số đo hợp lệ. Lượt này được xếp lại sau B7. Không đổi hash, dữ liệu hoặc cấu hình.

## Dữ liệu, trạng thái và độ đúng

Dùng hai phần Extreme đã khóa của Phase 2. Chọn theo thứ tự xuất bản. Lịch sử 5.000 là tập con của 20.000, cả hai giữ 800 bài cũ. Bài bổ sung gồm cả tin thông thường nên tỷ lệ tai nạn có thể khác. Không dùng nhãn tương lai để quyết định trong lúc chạy. B7 dùng các tiền tố của một chuỗi bài thực, không tái sử dụng một đoạn tin để tạo tải. Số theo giờ thu, giờ xuất bản và tệp crawl được lưu riêng. Một tệp có thể chứa cả đợt nhập lịch sử.

L1 dùng 24 giờ, L2 4 giờ và lịch sử Gold dựng bằng Batch 72 giờ. Đếm bài L1 đủ điều kiện thời gian trước khi kiểm tra tương thích. Sau lượt đo, dùng mốc xuất bản của từng anchor và thứ tự thêm để đếm sự kiện có thể xét trong 4 giờ trước mỗi tin. Chỉ số này khác số ứng viên sau lọc vị trí. Số dòng trong chỉ mục sự kiện được báo theo đơn vị sự kiện. Số byte tệp DuckDB gồm cả bảng và chỉ mục. Chưa đo riêng thời lượng của từng checkpoint. Thời gian lookup L1 bao gồm trích đặc trưng và kiểm tra điều kiện chặn. Thời gian quyết định L1 gồm cả fit TF-IDF. Số lần gọi dense đếm lần gọi encoder thực, bên cạnh số bài có ứng viên.

Mỗi lượt tạo topic, group, checkpoint, bản sao state và đường dẫn HDFS riêng. Làm nóng bằng dữ liệu pilot tách biệt, sau đó khôi phục snapshot nghiệp vụ. Đo P99 nếu đủ 100 tin. Kiểm tra danh sách khóa, số bản ghi, SHA-256 khi đọc lại ORC và các hash logic của bài, quyết định trùng, liên kết, metadata và review theo thành viên. Lượt đầu S0 là tham chiếu sau kiểm tra nội bộ. Mọi lượt còn lại đối chiếu S0. Tính tương đương với S0 không đo độ chính xác nghiệp vụ. Thử thách 400 bài riêng giúp kiểm tra các trường hợp ít gặp, không gộp vào B4.

## Phân loại tải

Producer gửi độc lập với tốc độ consumer. Lag là số tin đã bắt đầu gửi trừ số đã ghi bền vững, kể cả tin chờ ACK. Đo throughput trong 120 giây, throughput toàn lượt gồm xả hàng và độ dốc của lag trung bình theo khoảng 10 giây. Kiểm tra tốc độ producer và ACK sai lệch tối đa 2%, P95 sai lịch tối đa nửa chu kỳ và không quá 100 ms. Nếu trượt điều kiện này thì không quy lỗi bão hòa cho processor.

- Stable yêu cầu throughput trong 96 giây cuối đạt ít nhất 98% tốc độ đặt, lag tăng tối đa 1% tốc độ đặt và cuối cửa sổ còn tối đa 3 giây công việc.
- Saturated khi throughput dưới 90% và tốc độ tăng lag trên 5% tải đặt.
- Backlogged cho các trường hợp còn lại đã xử lý hết, qua kiểm tra và không có cảnh báo RAM.
- Failed cho lỗi, thiếu kết quả, sai đầu ra, quá hạn hoặc trượt điều kiện tài nguyên, producer. Cảnh báo RAM khi trung bình 30 giây cuối trên 90% giới hạn và tăng ít nhất 512 MiB so với 30 giây đầu.

Báo riêng CPU, RAM của toàn cgroup kể cả driver, JVM, worker, producer và DuckDB. Kafka và HDFS nằm ngoài cgroup. Đo tiến trình chung trên một máy. S1 song song phần chuẩn hóa và trích xuất. Spark chạy UDF trên executor theo partition. Flink có checkpoint và trạng thái offset, chuyển từng tin đến writer Python qua HTTP. Mọi engine dùng chung đường ghi tuần tự cho L1/L2. Từ phép thử này không thể suy ra giới hạn của cluster nhiều máy hoặc hành vi lâu dài.

## Tái lập

Sau khi hoàn tất [thiết lập gốc](README.md), chạy từ thư mục dự án với Docker và môi trường Python sẵn có. Dùng volume gốc ở chế độ chỉ đọc. Chờ mọi lượt trước dừng hẳn.

```powershell
./phase3/extend.ps1 -Stage prepare
./phase3/extend.ps1 -Stage measure
./phase3/extend.ps1 -Stage diagnostic
```

Bước chuẩn bị kiểm tra checksum, dựng snapshot, chạy test và smoke cả năm engine rồi khóa manifest. Giữ nguyên snapshot cho mọi lần tiếp tục. Giới hạn chờ nạp state và xác minh là 900 giây mỗi bước, xả hàng tối đa 1.800 giây ngoài cửa sổ gửi. Lệnh measure bỏ qua lượt đạt cùng hash. Thêm `-Retry` để thử lại lượt lỗi có kiểm soát. Các tệp cũ được giữ nguyên. Theo dõi bằng `.venv/Scripts/python.exe -m phase3.progress --pid <PID> --log <file-log>` hoặc bỏ tham số để chụp một lần.

Báo cáo dùng trọng số 30/25/20/10/10/5. Kịch bản hiện tại dùng latency trace thực và kết hợp chi phí B1/B6 với B7 Normal. Khi mở rộng dùng latency và tài nguyên High. Khi tải cao liên tục dùng Extreme và thời gian xả hàng cho tiêu chí xử lý dồn. B4 dùng tỷ số P95 tại 20.000 và 50. Tiêu chí throughput chia đều điểm B3 và B7. Khi đã thử đủ và không có mức ổn định, phần này nhận 0 điểm. Không ghi throughput đo được bằng 0 thay cho dữ liệu thiếu.
